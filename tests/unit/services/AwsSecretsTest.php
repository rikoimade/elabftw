<?php

declare(strict_types=1);

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Services;

use Aws\Credentials\Credentials;
use Elabftw\Elabftw\Env;
use Elabftw\Elabftw\S3Config;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Storage\S3;
use League\Flysystem\Filesystem;
use PHPUnit\Framework\TestCase;

use function array_column;
use function bin2hex;
use function dirname;
use function file_put_contents;
use function is_dir;
use function is_file;
use function mkdir;
use function putenv;
use function random_bytes;
use function str_repeat;
use function unlink;

final class AwsSecretsTest extends TestCase
{
    /** @var list<string> */
    private array $tempFiles = array();

    /** @var list<string> */
    private array $touchedEnvKeys = array();

    protected function tearDown(): void
    {
        foreach ($this->touchedEnvKeys as $key) {
            putenv($key);
        }
        $this->touchedEnvKeys = array();

        foreach ($this->tempFiles as $file) {
            if (is_file($file)) {
                @unlink($file);
            }
        }
        $this->tempFiles = array();
    }

    public function testEnvAsStringReadsDockerSecretFile(): void
    {
        $path = $this->createSecretFile("super-secret-db-pass\n");
        $this->setEnv('TEST_DOCKER_SECRET', '');
        $this->setEnv('TEST_DOCKER_SECRET_FILE', $path);

        $this->assertTrue(Env::hasSecretFile('TEST_DOCKER_SECRET'));
        $this->assertFalse(Env::hasPlaintextEnv('TEST_DOCKER_SECRET'));
        $this->assertSame('super-secret-db-pass', Env::asString('TEST_DOCKER_SECRET'));
    }

    public function testEnvAsStringPrefersDirectEnvWhenBothSet(): void
    {
        $path = $this->createSecretFile("from-file\n");
        $this->setEnv('TEST_PREF_SECRET', 'from-env');
        $this->setEnv('TEST_PREF_SECRET_FILE', $path);

        $this->assertSame('from-env', Env::asString('TEST_PREF_SECRET'));
    }

    public function testEnvAsStringThrowsWhenSecretFileMissing(): void
    {
        $this->setEnv('TEST_MISSING_SECRET', '');
        $this->setEnv('TEST_MISSING_SECRET_FILE', dirname(__DIR__, 2) . '/_output/does-not-exist-' . bin2hex(random_bytes(4)));

        $this->expectException(ImproperActionException::class);
        Env::asString('TEST_MISSING_SECRET');
    }

    public function testS3AcceptsNullCredentialsForIamRoleProviderChain(): void
    {
        $storage = new S3(null, new S3Config(bucketName: 'my-bucket', region: 'ap-southeast-1', pathPrefix: 'uploads'));
        $this->assertInstanceOf(Filesystem::class, $storage->getFs());
        $this->assertSame('s3://my-bucket/uploads/sample.bin', $storage->getAbsoluteUri('sample.bin'));
    }

    public function testRdsIamAuthGeneratesValidSigV4Token(): void
    {
        $creds = new Credentials('AKIAIOSFODNN7EXAMPLE', 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY', 'FwoGZXIvYXdzEBYaTESTTOKEN');
        $token = AwsRdsIamAuth::generateToken(
            host: 'mydb.abcdef123456.ap-southeast-1.rds.amazonaws.com',
            port: 3306,
            username: 'elabftw_iam',
            region: 'ap-southeast-1',
            credentials: $creds,
            lifetimeMinutes: 15,
            startTime: 1700000000,
        );

        $this->assertStringStartsWith('mydb.abcdef123456.ap-southeast-1.rds.amazonaws.com:3306/?', $token);
        $this->assertStringNotContainsString('https://', $token);
        $this->assertStringContainsString('Action=connect', $token);
        $this->assertStringContainsString('DBUser=elabftw_iam', $token);
        $this->assertStringContainsString('X-Amz-Algorithm=AWS4-HMAC-SHA256', $token);
        $this->assertStringContainsString('ap-southeast-1%2Frds-db%2Faws4_request', $token);
        $this->assertStringContainsString('X-Amz-Expires=900', $token);
        $this->assertStringContainsString('X-Amz-Security-Token=FwoGZXIvYXdzEBYaTESTTOKEN', $token);
        $this->assertStringContainsString('X-Amz-Signature=', $token);
    }

    public function testRdsIamAuthRejectsMissingRegion(): void
    {
        $creds = new Credentials('AKIAIOSFODNN7EXAMPLE', 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY');
        $this->expectException(ImproperActionException::class);
        AwsRdsIamAuth::generateToken('mydb.rds.amazonaws.com', 3306, 'elabftw_iam', '', $creds);
    }

    public function testSecurityAuditFlagsPlaintextAwsSecretAndRdsIamMisconfig(): void
    {
        $baseConfig = array(
            'local_register' => '0',
            'admin_validate' => '1',
            'email_domain' => '',
            'enforce_mfa' => '2',
            'min_password_length' => '12',
            'autologout_time' => '3600',
            'login_tries' => '5',
            'anon_users' => '0',
            'saml_toggle' => '0',
            'smtp_verify_cert' => '1',
            'uploads_storage' => '2',
            's3_verify_cert' => '1',
            's3_exports_toggle' => '0',
            'proxy' => '',
            'schema' => '999',
        );
        $baseIni = array(
            'display_errors' => '0',
            'expose_php' => '0',
            'session.cookie_httponly' => '1',
            'session.use_strict_mode' => '1',
        );

        // Plaintext AWS secret key -> warn
        $svcPlain = new SecurityAuditService(
            configOverride: $baseConfig,
            envOverride: array(
                'DEV_MODE' => 'false',
                'SITE_URL' => 'https://eln.example.org',
                'SECRET_KEY' => 'def00000' . str_repeat('a1', 64),
                'ELAB_AWS_SECRET_KEY' => 'plaintext-secret',
            ),
            iniOverride: $baseIni,
        );
        $byIdPlain = array_column($svcPlain->runAudit(false)['posture'], null, 'id');
        $this->assertSame('warn', $byIdPlain['secrets.handling']['status']);

        // RDS IAM auth without DB_CERT_PATH -> warn
        $svcRdsWarn = new SecurityAuditService(
            configOverride: $baseConfig,
            envOverride: array(
                'DEV_MODE' => 'false',
                'SITE_URL' => 'https://eln.example.org',
                'SECRET_KEY_FILE' => '/run/secrets/secret_key',
                'SECRET_KEY' => 'def00000' . str_repeat('a1', 64),
                'DB_IAM_AUTH' => 'true',
                'DB_CERT_PATH' => '',
            ),
            iniOverride: $baseIni,
        );
        $byIdRdsWarn = array_column($svcRdsWarn->runAudit(false)['posture'], null, 'id');
        $this->assertSame('warn', $byIdRdsWarn['secrets.handling']['status']);

        // RDS IAM auth with DB_CERT_PATH + non-persistent connections -> pass
        $svcRdsOk = new SecurityAuditService(
            configOverride: $baseConfig,
            envOverride: array(
                'DEV_MODE' => 'false',
                'SITE_URL' => 'https://eln.example.org',
                'SECRET_KEY_FILE' => '/run/secrets/secret_key',
                'SECRET_KEY' => 'def00000' . str_repeat('a1', 64),
                'DB_IAM_AUTH' => 'true',
                'DB_CERT_PATH' => '/etc/ssl/cert.pem',
                'USE_PERSISTENT_MYSQL_CONN' => 'false',
            ),
            iniOverride: $baseIni,
        );
        $byIdRdsOk = array_column($svcRdsOk->runAudit(false)['posture'], null, 'id');
        $this->assertSame('pass', $byIdRdsOk['secrets.handling']['status']);
    }

    private function setEnv(string $key, string $value): void
    {
        $this->touchedEnvKeys[] = $key;
        putenv($key . '=' . $value);
    }

    private function createSecretFile(string $content): string
    {
        $dir = dirname(__DIR__, 2) . '/_output';
        if (!is_dir($dir)) {
            mkdir($dir, 0o755, true);
        }
        $path = $dir . '/secret-test-' . bin2hex(random_bytes(6));
        file_put_contents($path, $content);
        $this->tempFiles[] = $path;
        return $path;
    }
}
