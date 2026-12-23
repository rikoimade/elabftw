<?php

declare(strict_types=1);

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Models;

use Elabftw\Elabftw\Db;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Services\SecurityAuditService;
use Elabftw\Traits\TestsUtilsTrait;
use GuzzleHttp\Client;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpFoundation\InputBag;

use function array_column;
use function json_encode;
use function str_repeat;

use const JSON_THROW_ON_ERROR;

final class SecurityAuditTest extends TestCase
{
    use TestsUtilsTrait;

    private Db $db;

    protected function setUp(): void
    {
        $this->db = Db::getConnection();
        $this->db->beginTransaction();
    }

    protected function tearDown(): void
    {
        if ($this->db->inTransaction()) {
            $this->db->rollBack();
        }
    }

    public function testAnonymousUserIsForbidden(): void
    {
        $audit = new SecurityAudit(new AnonymousUser(1));
        $this->expectException(ForbiddenException::class);
        $audit->readAll();
    }

    public function testRegularUserIsForbidden(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $audit = new SecurityAudit($user);
        $this->expectException(ForbiddenException::class);
        $audit->readAll();
    }

    public function testTeamAdminNonSysadminIsForbidden(): void
    {
        $admin = $this->getFreshAdminInTeam(1);
        $audit = new SecurityAudit($admin);
        $this->expectException(ForbiddenException::class);
        $audit->readAll();
    }

    public function testSysadminCanRunOfflineAudit(): void
    {
        $sysadmin = $this->getFreshSysadminInTeam(1);
        $service = new SecurityAuditService(
            configOverride: $this->getHardenedConfig(),
            envOverride: $this->getHardenedEnv(),
            iniOverride: $this->getHardenedIni(),
        );
        $audit = new SecurityAudit($sysadmin, $service);

        $report = $audit->readAll($audit->getQueryParams(new InputBag(array())));
        $this->assertFalse($report['online_cve_checked']);
        $this->assertIsInt($report['score']);
        $this->assertGreaterThanOrEqual(90, $report['score']);
        $this->assertNotEmpty($report['posture']);
        $this->assertSame(0, $report['summary']['posture']['fail']);
        $this->assertTrue($report['dependencies']['lockfiles']['composer_lock']['present']);
        $this->assertTrue($report['dependencies']['lockfiles']['yarn_lock']['present']);
    }

    public function testInsecurePostureDetectsCriticalAndHighFailures(): void
    {
        $service = new SecurityAuditService(
            configOverride: array(
                'local_register' => '1',
                'admin_validate' => '0',
                'email_domain' => '',
                'enforce_mfa' => '0',
                'min_password_length' => '6',
                'autologout_time' => '0',
                'login_tries' => '0',
                'anon_users' => '1',
                'saml_toggle' => '1',
                'saml_debug' => '1',
                'saml_strict' => '0',
                'smtp_verify_cert' => '0',
                'uploads_storage' => '1',
                's3_exports_toggle' => '0',
                'proxy' => '',
                'schema' => '999',
            ),
            envOverride: array(
                'DEV_MODE' => 'false',
                'SITE_URL' => 'http://insecure.example.local',
                'DISABLE_HTTPS' => 'false',
                'SECRET_KEY' => SecurityAuditService::KNOWN_DEV_SECRET_KEY,
            ),
            iniOverride: array(
                'display_errors' => '1',
                'expose_php' => '1',
                'session.cookie_httponly' => '0',
                'session.use_strict_mode' => '0',
            ),
        );

        $report = $service->runAudit(online: false);
        $byId = array_column($report['posture'], null, 'id');

        $this->assertSame('fail', $byId['transport.https']['status']);
        $this->assertSame('high', $byId['transport.https']['severity']);
        $this->assertSame('fail', $byId['crypto.secret_key']['status']);
        $this->assertSame('critical', $byId['crypto.secret_key']['severity']);
        $this->assertSame('fail', $byId['auth.registration']['status']);
        $this->assertSame('fail', $byId['auth.password_length']['status']);
        $this->assertSame('fail', $byId['auth.saml']['status']);
        $this->assertSame('fail', $byId['transport.tls_verify']['status']);
        $this->assertSame('warn', $byId['php.hardening']['status']);
        $this->assertTrue(SecurityAuditService::exceedsThreshold($report, 'critical'));
    }

    public function testVersionMatchesConstraintHandlesPackagistSyntax(): void
    {
        $this->assertTrue(SecurityAuditService::versionMatchesConstraint('3.31.0', '>=3.0.0,<3.32.1'));
        $this->assertFalse(SecurityAuditService::versionMatchesConstraint('3.32.1', '>=3.0.0,<3.32.1'));
        $this->assertTrue(SecurityAuditService::versionMatchesConstraint('3.5.0', '>=3.0.0 <3.8.4|<2.72.6'));
        $this->assertFalse(SecurityAuditService::versionMatchesConstraint('3.16.1', '>=3.0.0 <3.8.4|<2.72.6'));
        $this->assertFalse(SecurityAuditService::versionMatchesConstraint('4.5.0', '<2.21.1||>=3.0.0 <3.8.1||>=4.0.0 <4.3.1'));
        $this->assertTrue(SecurityAuditService::versionMatchesConstraint('4.2.0', '<2.21.1||>=3.0.0 <3.8.1||>=4.0.0 <4.3.1'));
        $this->assertTrue(SecurityAuditService::versionMatchesConstraint('v2.6.10', '<=2.6.10'));
        $this->assertFalse(SecurityAuditService::versionMatchesConstraint('v2.6.12', '<=2.6.10'));
    }

    public function testClassifyJsPackageScopeSeparatesRuntimeAndBuild(): void
    {
        $this->assertSame('runtime', SecurityAuditService::classifyJsPackageScope('dompurify'));
        $this->assertSame('runtime', SecurityAuditService::classifyJsPackageScope('cytoscape'));
        $this->assertSame('runtime', SecurityAuditService::classifyJsPackageScope('@fullcalendar/core'));
        $this->assertSame('build', SecurityAuditService::classifyJsPackageScope('eslint'));
        $this->assertSame('build', SecurityAuditService::classifyJsPackageScope('webpack'));
        $this->assertSame('build', SecurityAuditService::classifyJsPackageScope('brace-expansion'));
    }

    public function testOnlineAuditParsesMockedPackagistAndOsvResponses(): void
    {
        $packagistBody = json_encode(array(
            'advisories' => array(
                'twig/twig' => array(
                    array(
                        'advisoryId' => 'PKSA-test-0001',
                        'cve' => 'CVE-2099-0001',
                        'title' => 'Synthetic test advisory for Twig',
                        'link' => 'https://example.invalid/advisory',
                        'affectedVersions' => '>=1.0.0,<99.0.0',
                        'severity' => 'high',
                    ),
                ),
            ),
        ), JSON_THROW_ON_ERROR);

        $emptyOsvChunk = json_encode(array('results' => array()), JSON_THROW_ON_ERROR);

        // 1 Packagist request + up to 4 OSV batch chunks (1450+ yarn packages / 500)
        $mock = new MockHandler(array(
            new Response(200, array('Content-Type' => 'application/json'), $packagistBody),
            new Response(200, array('Content-Type' => 'application/json'), $emptyOsvChunk),
            new Response(200, array('Content-Type' => 'application/json'), $emptyOsvChunk),
            new Response(200, array('Content-Type' => 'application/json'), $emptyOsvChunk),
            new Response(200, array('Content-Type' => 'application/json'), $emptyOsvChunk),
        ));
        $client = new Client(array('handler' => HandlerStack::create($mock), 'http_errors' => false));

        $sysadmin = $this->getFreshSysadminInTeam(1);
        $service = new SecurityAuditService(
            configOverride: $this->getHardenedConfig(),
            envOverride: $this->getHardenedEnv(),
            iniOverride: $this->getHardenedIni(),
            httpClient: $client,
        );
        $audit = new SecurityAudit($sysadmin, $service);

        $report = $audit->readAll($audit->getQueryParams(new InputBag(array('online' => '1'))));
        $this->assertTrue($report['online_cve_checked']);
        $this->assertSame(1, $report['summary']['dependencies']['runtime_total']);
        $this->assertSame('CVE-2099-0001', $report['dependencies']['advisories'][0]['id']);
        $this->assertTrue(SecurityAuditService::exceedsThreshold($report, 'high'));
        $this->assertFalse(SecurityAuditService::exceedsThreshold($report, 'critical'));
    }

    /**
     * @return array<string, string>
     */
    private function getHardenedConfig(): array
    {
        return array(
            'local_register' => '1',
            'admin_validate' => '1',
            'email_domain' => 'example.org',
            'enforce_mfa' => '2',
            'min_password_length' => '14',
            'autologout_time' => '3600',
            'login_tries' => '5',
            'anon_users' => '0',
            'saml_toggle' => '0',
            'smtp_verify_cert' => '1',
            'uploads_storage' => '1',
            's3_exports_toggle' => '0',
            'proxy' => '',
            'schema' => '999',
        );
    }

    /**
     * @return array<string, string>
     */
    private function getHardenedEnv(): array
    {
        return array(
            'DEV_MODE' => 'false',
            'SITE_URL' => 'https://eln.example.org',
            'DISABLE_HTTPS' => 'false',
            'SECRET_KEY' => 'def00000' . str_repeat('a1', 64),
        );
    }

    /**
     * @return array<string, string>
     */
    private function getHardenedIni(): array
    {
        return array(
            'display_errors' => '0',
            'expose_php' => '0',
            'session.cookie_httponly' => '1',
            'session.use_strict_mode' => '1',
        );
    }
}
