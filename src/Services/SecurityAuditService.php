<?php

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Services;

use Elabftw\Elabftw\BuildInfo;
use Elabftw\Elabftw\Db;
use Elabftw\Elabftw\Env;
use Elabftw\Elabftw\FsTools;
use Elabftw\Elabftw\Migrations;
use Elabftw\Elabftw\SchemaVersionChecker;
use Elabftw\Models\Config;
use GuzzleHttp\Client;
use GuzzleHttp\ClientInterface;
use GuzzleHttp\Pool;
use GuzzleHttp\Psr7\Request as Psr7Request;
use PDO;
use Psr\Http\Message\ResponseInterface;
use Throwable;

use function array_chunk;
use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_merge;
use function array_slice;
use function array_unique;
use function array_values;
use function count;
use function ctype_xdigit;
use function date;
use function dirname;
use function explode;
use function file_exists;
use function file_get_contents;
use function fileperms;
use function http_build_query;
use function implode;
use function in_array;
use function ini_get;
use function is_array;
use function is_dir;
use function is_file;
use function is_numeric;
use function is_string;
use function json_decode;
use function json_encode;
use function ltrim;
use function preg_match;
use function preg_replace;
use function preg_split;
use function sprintf;
use function str_ends_with;
use function str_starts_with;
use function strlen;
use function strtolower;
use function substr;
use function trim;
use function usort;
use function version_compare;

use const DATE_ATOM;
use const JSON_THROW_ON_ERROR;
use const PHP_VERSION;

/**
 * Self-contained security posture and dependency CVE scanner.
 *
 * Designed to run both inside the deployed production container (no external
 * binaries, read-only root filesystem safe) and from `bin/console security:audit`.
 */
final class SecurityAuditService
{
    public const string KNOWN_DEV_SECRET_KEY = 'def00000f5e0c2bfb43329f40718b0b575c06fe2d8f464df07cf73df2ebe9324a7bf898e858404cb873f4a143ddd48d599ffd40f68a805916413d0f576843396053e23e5';

    private const string PACKAGIST_ADVISORIES_URL = 'https://packagist.org/api/security-advisories/';

    private const string OSV_QUERYBATCH_URL = 'https://api.osv.dev/v1/querybatch';

    private const string OSV_VULN_URL_PREFIX = 'https://api.osv.dev/v1/vulns/';

    private const int OSV_MAX_DETAIL_LOOKUPS = 80;

    private const array SEVERITY_RANK = array(
        'critical' => 4,
        'high' => 3,
        'medium' => 2,
        'moderate' => 2,
        'low' => 1,
        'info' => 0,
        'unknown' => 0,
    );

    /**
     * JS packages known to be bundled into browser-executed assets (vs build/lint/dev tools).
     */
    private const array RUNTIME_JS_PACKAGES = array(
        '3dmol',
        '@blueprintjs/datetime',
        '@blueprintjs/select',
        '@deltablot/dropzone',
        '@deltablot/malle',
        '@e965/xlsx',
        '@fancyapps/fancybox',
        '@fullcalendar/bootstrap',
        '@fullcalendar/core',
        '@fullcalendar/daygrid',
        '@fullcalendar/interaction',
        '@fullcalendar/list',
        '@fullcalendar/timegrid',
        '@fullcalendar/timeline',
        '@jspreadsheet-ce/react',
        '@mathjax/mathjax-mhchem-font-extension',
        '@mathjax/mathjax-newcm-font',
        '@mathjax/src',
        '@opencloning/tg-oss-bio-parsers',
        '@opencloning/tg-oss-ove',
        '@opencloning/tg-oss-ui',
        '@xmldom/xmldom',
        'ag-grid-community',
        'ag-grid-react',
        'bootstrap',
        'bootstrap-markdown-fa5',
        'cytoscape',
        'diff-match-patch',
        'dompurify',
        'fast-xml-parser',
        'i18next',
        'immutable',
        'jquery',
        'jquery-ui',
        'jsoneditor',
        'jspreadsheet-ce',
        'jsuites',
        'ketcher-core',
        'ketcher-react',
        'ketcher-standalone',
        'lodash',
        'lodash-es',
        'luxon',
        'marked',
        'papaparse',
        'popper.js',
        'prismjs',
        'qs',
        'react',
        'react-dom',
        'react-markdown',
        'svelte',
        'tinymce',
        'tom-select',
    );

    private readonly string $rootDir;

    private readonly ClientInterface $httpClient;

    /**
     * @param array<string, mixed>|null $configOverride
     * @param array<string, string>|null $envOverride
     * @param array<string, string>|null $iniOverride
     */
    public function __construct(
        private readonly ?Db $Db = null,
        private readonly ?array $configOverride = null,
        private readonly ?array $envOverride = null,
        private readonly ?array $iniOverride = null,
        ?string $rootDir = null,
        ?ClientInterface $httpClient = null,
    ) {
        $this->rootDir = $rootDir ?? dirname(__DIR__, 2);
        $this->httpClient = $httpClient ?? new Client(array(
            'timeout' => 15.0,
            'connect_timeout' => 5.0,
            'http_errors' => false,
        ));
    }

    /**
     * Run full security audit (runtime posture + optional live dependency CVE scan).
     *
     * @return array<string, mixed>
     */
    public function runAudit(bool $online = false): array
    {
        $configArr = $this->getConfigArr();
        $posture = $this->runPostureChecks($configArr);
        $dependencies = $this->runDependencyScan($online, (string) ($configArr['proxy'] ?? ''));

        $postureSummary = $this->summarizePosture($posture);
        $depSummary = $dependencies['summary'];

        $score = $this->computeScore($posture, $dependencies['advisories']);

        return array(
            'generated_at' => date(DATE_ATOM),
            'version' => BuildInfo::VERSION,
            'php_version' => PHP_VERSION,
            'online_cve_checked' => $online,
            'score' => $score,
            'summary' => array(
                'posture' => $postureSummary,
                'dependencies' => $depSummary,
            ),
            'posture' => $posture,
            'dependencies' => $dependencies,
        );
    }

    /**
     * Check whether an audit report should fail for a given severity threshold.
     *
     * @param array<string, mixed> $report
     */
    public static function exceedsThreshold(array $report, string $threshold, bool $includeBuildDeps = false): bool
    {
        $threshold = strtolower(trim($threshold));
        if ($threshold === '' || $threshold === 'none') {
            return false;
        }
        $minRank = self::SEVERITY_RANK[$threshold] ?? 3;

        $posture = is_array($report['posture'] ?? null) ? $report['posture'] : array();
        foreach ($posture as $finding) {
            if (!is_array($finding)) {
                continue;
            }
            if (($finding['status'] ?? 'pass') !== 'fail') {
                continue;
            }
            $rank = self::SEVERITY_RANK[strtolower((string) ($finding['severity'] ?? 'info'))] ?? 0;
            if ($rank >= $minRank) {
                return true;
            }
        }

        $deps = is_array($report['dependencies'] ?? null) ? $report['dependencies'] : array();
        $advisories = is_array($deps['advisories'] ?? null) ? $deps['advisories'] : array();
        foreach ($advisories as $adv) {
            if (!is_array($adv)) {
                continue;
            }
            $scope = (string) ($adv['scope'] ?? 'build');
            if (!$includeBuildDeps && $scope !== 'runtime') {
                continue;
            }
            $rank = self::SEVERITY_RANK[strtolower((string) ($adv['severity'] ?? 'unknown'))] ?? 0;
            if ($rank >= $minRank) {
                return true;
            }
        }

        return false;
    }

    /**
     * Match a package version against a Packagist constraint string such as
     * ">=3.0.0,<3.32.1|>=2.0.0,<2.15.0" or "<2.21.1||>=3.0.0 <3.8.1".
     */
    public static function versionMatchesConstraint(string $version, string $constraint): bool
    {
        $normalizedVersion = ltrim(trim($version), 'vV');
        if ($normalizedVersion === '' || trim($constraint) === '') {
            return false;
        }

        $orClauses = preg_split('/\|+/', $constraint);
        if (!is_array($orClauses)) {
            return false;
        }

        foreach ($orClauses as $orClause) {
            $orClause = trim($orClause);
            if ($orClause === '') {
                continue;
            }
            // Collapse whitespace immediately after comparison operators so space-separated
            // AND clauses like ">=3.0.0 <3.8.4" split cleanly into two tokens.
            $normalizedClause = preg_replace('/(<=|>=|!=|==|<|>|=)\s+/', '$1', $orClause);
            if (!is_string($normalizedClause)) {
                continue;
            }
            $andParts = preg_split('/[,\s]+/', trim($normalizedClause));
            if (!is_array($andParts)) {
                continue;
            }
            $allMatched = true;
            foreach ($andParts as $part) {
                $part = trim($part);
                if ($part === '') {
                    continue;
                }
                if (preg_match('/^(<=|>=|!=|==|<|>|=)v?([^\s,|]+)$/', $part, $m) !== 1) {
                    $allMatched = false;
                    break;
                }
                $op = match ($m[1]) {
                    '<=' => '<=',
                    '>=' => '>=',
                    '!=' => '!=',
                    '<' => '<',
                    '>' => '>',
                    default => '==',
                };
                $target = trim($m[2]);
                if (!version_compare($normalizedVersion, $target, $op)) {
                    $allMatched = false;
                    break;
                }
            }
            if ($allMatched) {
                return true;
            }
        }

        return false;
    }

    /**
     * Parse Composer packages from composer.lock into runtime and dev lists.
     *
     * @return array{runtime: list<array{name: string, version: string}>, dev: list<array{name: string, version: string}>, present: bool}
     */
    public function parseComposerLock(): array
    {
        $path = $this->rootDir . '/composer.lock';
        if (!is_file($path)) {
            return array('runtime' => array(), 'dev' => array(), 'present' => false);
        }

        $raw = @file_get_contents($path);
        if (!is_string($raw) || $raw === '') {
            return array('runtime' => array(), 'dev' => array(), 'present' => false);
        }

        $decoded = json_decode($raw, true);
        if (!is_array($decoded)) {
            return array('runtime' => array(), 'dev' => array(), 'present' => false);
        }

        $runtime = array();
        if (is_array($decoded['packages'] ?? null)) {
            foreach ($decoded['packages'] as $pkg) {
                if (is_array($pkg) && is_string($pkg['name'] ?? null) && is_string($pkg['version'] ?? null)) {
                    $runtime[] = array(
                        'name' => $pkg['name'],
                        'version' => ltrim($pkg['version'], 'vV'),
                    );
                }
            }
        }

        $dev = array();
        if (is_array($decoded['packages-dev'] ?? null)) {
            foreach ($decoded['packages-dev'] as $pkg) {
                if (is_array($pkg) && is_string($pkg['name'] ?? null) && is_string($pkg['version'] ?? null)) {
                    $dev[] = array(
                        'name' => $pkg['name'],
                        'version' => ltrim($pkg['version'], 'vV'),
                    );
                }
            }
        }

        return array('runtime' => $runtime, 'dev' => $dev, 'present' => true);
    }

    /**
     * Parse Yarn Berry yarn.lock into unique (name, version, scope) entries.
     *
     * @return array{packages: list<array{name: string, version: string, scope: string}>, present: bool}
     */
    public function parseYarnLock(): array
    {
        $path = $this->rootDir . '/yarn.lock';
        if (!is_file($path)) {
            return array('packages' => array(), 'present' => false);
        }

        $raw = @file_get_contents($path);
        if (!is_string($raw) || $raw === '') {
            return array('packages' => array(), 'present' => false);
        }

        $lines = preg_split('/\R/', $raw);
        if (!is_array($lines)) {
            return array('packages' => array(), 'present' => false);
        }

        $seen = array();
        $packages = array();
        $currentNames = array();

        foreach ($lines as $line) {
            if ($line !== '' && !str_starts_with($line, ' ') && !str_starts_with($line, '#') && str_ends_with($line, ':')) {
                $currentNames = array();
                $header = substr($line, 0, -1);
                foreach (explode(', ', $header) as $part) {
                    $part = trim($part, " \t\"'");
                    if (preg_match('/^(@?[^@]+)@npm:/', $part, $m) === 1) {
                        $currentNames[] = $m[1];
                    }
                }
                $currentNames = array_values(array_unique($currentNames));
            } elseif (str_starts_with($line, '  version: ') && count($currentNames) > 0) {
                $version = trim(substr($line, 11), " \t\"'");
                foreach ($currentNames as $name) {
                    $key = $name . '@' . $version;
                    if (!isset($seen[$key])) {
                        $seen[$key] = true;
                        $packages[] = array(
                            'name' => $name,
                            'version' => $version,
                            'scope' => self::classifyJsPackageScope($name),
                        );
                    }
                }
                $currentNames = array();
            }
        }

        return array('packages' => $packages, 'present' => true);
    }

    public static function classifyJsPackageScope(string $packageName): string
    {
        if (in_array($packageName, self::RUNTIME_JS_PACKAGES, true)) {
            return 'runtime';
        }
        if (
            str_starts_with($packageName, '@fullcalendar/')
            || str_starts_with($packageName, '@mathjax/')
            || str_starts_with($packageName, '@opencloning/')
            || str_starts_with($packageName, 'ketcher-')
        ) {
            return 'runtime';
        }
        return 'build';
    }

    /**
     * @return array<string, mixed>
     */
    private function getConfigArr(): array
    {
        if ($this->configOverride !== null) {
            return $this->configOverride;
        }
        return Config::getConfig()->configArr;
    }

    private function getEnvString(string $key): string
    {
        if ($this->envOverride !== null) {
            return trim($this->envOverride[$key] ?? '');
        }
        return Env::asString($key);
    }

    private function getEnvBool(string $key): bool
    {
        if ($this->envOverride !== null) {
            return strtolower(trim($this->envOverride[$key] ?? '')) === 'true';
        }
        return Env::asBool($key);
    }

    private function isPlaintextEnv(string $key): bool
    {
        if ($this->envOverride !== null) {
            return trim($this->envOverride[$key] ?? '') !== '';
        }
        return Env::hasPlaintextEnv($key);
    }

    private function isSecretFileEnv(string $key): bool
    {
        if ($this->envOverride !== null) {
            return trim($this->envOverride[$key . '_FILE'] ?? '') !== '';
        }
        return Env::hasSecretFile($key);
    }

    private function getIniValue(string $key): string
    {
        if ($this->iniOverride !== null && array_key_exists($key, $this->iniOverride)) {
            return $this->iniOverride[$key];
        }
        $val = ini_get($key);
        return is_string($val) ? trim($val) : '';
    }

    /**
     * @param array<string, mixed> $configArr
     * @return list<array<string, string>>
     */
    private function runPostureChecks(array $configArr): array
    {
        $findings = array();

        // 1. DEV_MODE
        $devMode = $this->getEnvBool('DEV_MODE');
        $findings[] = $this->finding(
            'env.dev_mode',
            'runtime',
            $devMode ? 'high' : 'info',
            $devMode ? 'fail' : 'pass',
            'Production mode (DEV_MODE)',
            $devMode
                ? 'DEV_MODE=true is active. Debug error pages and relaxed checks should never run in production.'
                : 'DEV_MODE is disabled.',
            'Set DEV_MODE=false in production environment configuration.',
        );

        // 2. HTTPS / SITE_URL
        $siteUrl = $this->getEnvString('SITE_URL');
        $disableHttps = $this->getEnvBool('DISABLE_HTTPS');
        $isHttpsUrl = str_starts_with(strtolower($siteUrl), 'https://');
        if ($siteUrl === '') {
            $findings[] = $this->finding(
                'transport.https',
                'transport',
                'medium',
                'warn',
                'HTTPS & SITE_URL configuration',
                'SITE_URL is not set in the container environment.',
                'Set SITE_URL=https://<your-domain> so cookies, redirects, and links enforce HTTPS.',
            );
        } elseif (!$isHttpsUrl) {
            $findings[] = $this->finding(
                'transport.https',
                'transport',
                'high',
                'fail',
                'HTTPS & SITE_URL configuration',
                sprintf('SITE_URL (%s) does not use https://. Credentials and session cookies can be exposed over plaintext HTTP.', $siteUrl),
                'Use an https:// SITE_URL and terminate TLS in nginx or a trusted reverse proxy.',
            );
        } elseif ($disableHttps) {
            $findings[] = $this->finding(
                'transport.https',
                'transport',
                'info',
                'pass',
                'HTTPS & SITE_URL configuration',
                sprintf('SITE_URL uses HTTPS (%s) with DISABLE_HTTPS=true (reverse-proxy TLS termination mode).', $siteUrl),
                'Ensure the reverse proxy enforces HTTPS and HSTS and forwards X-Forwarded-Proto.',
            );
        } else {
            $findings[] = $this->finding(
                'transport.https',
                'transport',
                'info',
                'pass',
                'HTTPS & SITE_URL configuration',
                sprintf('SITE_URL enforces HTTPS (%s) with container TLS enabled.', $siteUrl),
                'Keep TLS certificates renewed and valid.',
            );
        }

        // 3. SECRET_KEY strength & known dev key check
        $secretKey = $this->getEnvString('SECRET_KEY');
        if ($secretKey === '') {
            $findings[] = $this->finding(
                'crypto.secret_key',
                'crypto',
                'critical',
                'fail',
                'Application encryption key (SECRET_KEY)',
                'SECRET_KEY is empty. Encrypted secrets (SMTP/LDAP/S3 passwords) cannot be safely protected.',
                'Generate a unique key with `bin/console app:gen-secret-key` and set SECRET_KEY in .env.',
            );
        } elseif ($secretKey === self::KNOWN_DEV_SECRET_KEY) {
            $findings[] = $this->finding(
                'crypto.secret_key',
                'crypto',
                $devMode ? 'medium' : 'critical',
                $devMode ? 'warn' : 'fail',
                'Application encryption key (SECRET_KEY)',
                'SECRET_KEY matches the publicly known default development key from containers/elabdev/docker-compose.yml.',
                'Replace SECRET_KEY immediately with a freshly generated key via `bin/console app:gen-secret-key`.',
            );
        } elseif (strlen($secretKey) < 128 || !ctype_xdigit($secretKey)) {
            $findings[] = $this->finding(
                'crypto.secret_key',
                'crypto',
                'high',
                'fail',
                'Application encryption key (SECRET_KEY)',
                'SECRET_KEY does not look like a valid Defuse hex-encoded encryption key.',
                'Generate a valid Defuse key using `bin/console app:gen-secret-key`.',
            );
        } else {
            $findings[] = $this->finding(
                'crypto.secret_key',
                'crypto',
                'info',
                'pass',
                'Application encryption key (SECRET_KEY)',
                'SECRET_KEY is configured with a non-default Defuse hex key.',
                'Store a secure offline backup of SECRET_KEY; losing it makes encrypted config values unreadable.',
            );
        }

        // 4. Registration & Admin validation
        $localRegister = (string) ($configArr['local_register'] ?? '0') === '1';
        $adminValidate = (string) ($configArr['admin_validate'] ?? '1') === '1';
        $emailDomain = trim((string) ($configArr['email_domain'] ?? ''));
        if ($localRegister && !$adminValidate && $emailDomain === '') {
            $findings[] = $this->finding(
                'auth.registration',
                'auth',
                'high',
                'fail',
                'Self-registration access control',
                'Open local registration is enabled without admin validation or an email domain allowlist.',
                'Enable "Users need validation by admin after registration" or restrict allowed email domains in Sysconfig.',
            );
        } elseif ($localRegister && !$adminValidate) {
            $findings[] = $this->finding(
                'auth.registration',
                'auth',
                'medium',
                'warn',
                'Self-registration access control',
                sprintf('Local registration is restricted to domain(s) "%s", but admin validation is disabled.', $emailDomain),
                'Enable admin validation in Sysconfig → Security if you want manual approval of new accounts.',
            );
        } else {
            $findings[] = $this->finding(
                'auth.registration',
                'auth',
                'info',
                'pass',
                'Self-registration access control',
                $localRegister
                    ? 'Local registration requires admin validation before accounts become active.'
                    : 'Local self-registration is disabled.',
                'Keep admin validation enabled or restrict registration to institutional SSO.',
            );
        }

        // 5. MFA enforcement
        $enforceMfa = (string) ($configArr['enforce_mfa'] ?? '0');
        $findings[] = $this->finding(
            'auth.mfa_policy',
            'auth',
            $enforceMfa === '0' ? 'medium' : 'info',
            $enforceMfa === '0' ? 'warn' : 'pass',
            'Multi-Factor Authentication (2FA) policy',
            $enforceMfa === '0'
                ? '2FA is not enforced for any accounts (including Sysadmins and Admins).'
                : sprintf('2FA enforcement policy is active (level %s).', $enforceMfa),
            'Set "Enforce 2FA" in Sysconfig → Security at least for Admins/Sysadmins (or All users).',
        );

        // 6. Password length
        $minPwLen = (int) ($configArr['min_password_length'] ?? 12);
        if ($minPwLen < 8) {
            $findings[] = $this->finding(
                'auth.password_length',
                'auth',
                'high',
                'fail',
                'Minimum password length',
                sprintf('Minimum password length is %d characters (below 8).', $minPwLen),
                'Increase minimum password length to at least 12 characters in Sysconfig → Local auth.',
            );
        } elseif ($minPwLen < 12) {
            $findings[] = $this->finding(
                'auth.password_length',
                'auth',
                'medium',
                'warn',
                'Minimum password length',
                sprintf('Minimum password length is %d characters (recommended: >= 12).', $minPwLen),
                'Set minimum password length to 12 or higher in Sysconfig → Local auth.',
            );
        } else {
            $findings[] = $this->finding(
                'auth.password_length',
                'auth',
                'info',
                'pass',
                'Minimum password length',
                sprintf('Minimum password length is %d characters.', $minPwLen),
                'Keep minimum password length at 12+ characters.',
            );
        }

        // 7. Session idle timeout
        $autoLogout = (int) ($configArr['autologout_time'] ?? 0);
        $findings[] = $this->finding(
            'auth.autologout',
            'auth',
            $autoLogout <= 0 ? 'low' : 'info',
            $autoLogout <= 0 ? 'warn' : 'pass',
            'Inactive session auto-logout',
            $autoLogout <= 0
                ? 'Inactive sessions never automatically expire (autologout_time = 0).'
                : sprintf('Inactive sessions expire after %d seconds.', $autoLogout),
            'Configure an inactivity timeout (e.g. 3600–28800 seconds) in Sysconfig → Security for shared lab workstations.',
        );

        // 8. Login bruteforce threshold
        $loginTries = (int) ($configArr['login_tries'] ?? 3);
        $badLoginTries = $loginTries <= 0 || $loginTries > 15;
        $findings[] = $this->finding(
            'auth.login_tries',
            'auth',
            $badLoginTries ? 'medium' : 'info',
            $badLoginTries ? 'warn' : 'pass',
            'Login brute-force limit',
            $badLoginTries
                ? sprintf('Allowed login attempts is set to %d (too permissive or disabled).', $loginTries)
                : sprintf('Login lockout triggers after %d failed attempts.', $loginTries),
            'Keep allowed login attempts between 3 and 10 in Sysconfig → Security.',
        );

        // 9. Anonymous access
        $anonUsers = (string) ($configArr['anon_users'] ?? '0') === '1';
        $findings[] = $this->finding(
            'auth.anon_users',
            'auth',
            $anonUsers ? 'medium' : 'info',
            $anonUsers ? 'warn' : 'pass',
            'Anonymous unauthenticated access',
            $anonUsers
                ? 'Anonymous access is enabled; publicly shared entries can be read without signing in.'
                : 'Anonymous unauthenticated access is disabled.',
            'Disable anonymous access in Sysconfig unless public notebook sharing is explicitly intended.',
        );

        // 10. SAML security flags (only if enabled)
        if ((string) ($configArr['saml_toggle'] ?? '0') === '1') {
            $samlDebug = (string) ($configArr['saml_debug'] ?? '0') === '1';
            $samlStrict = (string) ($configArr['saml_strict'] ?? '1') === '1';
            $samlIssue = $samlDebug || !$samlStrict;
            $findings[] = $this->finding(
                'auth.saml',
                'auth',
                $samlIssue ? 'high' : 'info',
                $samlIssue ? 'fail' : 'pass',
                'SAML security flags',
                $samlIssue
                    ? sprintf('SAML is enabled with unsafe flags (saml_debug=%s, saml_strict=%s).', $samlDebug ? '1' : '0', $samlStrict ? '1' : '0')
                    : 'SAML strict mode is enabled and SAML debug mode is off.',
                'Disable SAML debug mode and enable SAML strict validation in Sysconfig → SAML.',
            );
        }

        // 11. Outbound TLS certificate verification (SMTP / S3)
        $tlsIssues = array();
        if ((string) ($configArr['smtp_verify_cert'] ?? '1') !== '1') {
            $tlsIssues[] = 'SMTP (smtp_verify_cert=0)';
        }
        if ((string) ($configArr['uploads_storage'] ?? '1') === '2' && (string) ($configArr['s3_verify_cert'] ?? '1') !== '1') {
            $tlsIssues[] = 'S3 uploads (s3_verify_cert=0)';
        }
        if ((string) ($configArr['s3_exports_toggle'] ?? '0') === '1' && (string) ($configArr['s3_exports_verify_cert'] ?? '1') !== '1') {
            $tlsIssues[] = 'S3 exports (s3_exports_verify_cert=0)';
        }
        $findings[] = $this->finding(
            'transport.tls_verify',
            'transport',
            count($tlsIssues) > 0 ? 'high' : 'info',
            count($tlsIssues) > 0 ? 'fail' : 'pass',
            'Outbound TLS certificate verification',
            count($tlsIssues) > 0
                ? 'TLS certificate verification is disabled for: ' . implode(', ', $tlsIssues)
                : 'TLS certificate verification is enabled for configured outbound services.',
            'Enable certificate verification for SMTP and S3 connections to prevent MITM attacks.',
        );

        // 12. PHP runtime hardening
        $displayErrors = $this->isIniTruthy($this->getIniValue('display_errors'));
        $exposePhp = $this->isIniTruthy($this->getIniValue('expose_php'));
        $cookieHttpOnly = $this->isIniTruthy($this->getIniValue('session.cookie_httponly'));
        $useStrictMode = $this->isIniTruthy($this->getIniValue('session.use_strict_mode'));
        $phpIssues = array();
        if ($displayErrors && !$devMode) {
            $phpIssues[] = 'display_errors is enabled';
        }
        if ($exposePhp) {
            $phpIssues[] = 'expose_php is enabled';
        }
        if (!$cookieHttpOnly) {
            $phpIssues[] = 'session.cookie_httponly is disabled';
        }
        if (!$useStrictMode) {
            $phpIssues[] = 'session.use_strict_mode is disabled';
        }
        $findings[] = $this->finding(
            'php.hardening',
            'php',
            count($phpIssues) > 0 ? 'medium' : 'info',
            count($phpIssues) > 0 ? 'warn' : 'pass',
            'PHP runtime & session hardening',
            count($phpIssues) > 0
                ? sprintf('PHP %s has hardening warnings: %s.', PHP_VERSION, implode('; ', $phpIssues))
                : sprintf('PHP %s runtime flags (display_errors, expose_php, httponly, strict_mode) are hardened.', PHP_VERSION),
            'Ensure php.ini disables display_errors and expose_php and enforces session.cookie_httponly and session.use_strict_mode.',
        );

        // 13. Webroot sensitive file exposure
        $exposedFiles = array();
        foreach (array('.env', 'config.php', '.git', 'composer.lock', 'yarn.lock', 'phpinfo.php') as $candidate) {
            if (file_exists($this->rootDir . '/web/' . $candidate)) {
                $exposedFiles[] = 'web/' . $candidate;
            }
        }
        $findings[] = $this->finding(
            'filesystem.webroot_exposure',
            'filesystem',
            count($exposedFiles) > 0 ? 'critical' : 'info',
            count($exposedFiles) > 0 ? 'fail' : 'pass',
            'Webroot sensitive file exposure',
            count($exposedFiles) > 0
                ? 'Sensitive files found inside public webroot: ' . implode(', ', $exposedFiles)
                : 'No sensitive configuration, lockfiles, or debug scripts detected inside web/.',
            'Remove sensitive files from web/ immediately; keep secrets strictly in container environment variables.',
        );

        // 14. Source directory world-writable check
        $worldWritable = array();
        foreach (array('src', 'web', 'bin') as $dir) {
            $full = $this->rootDir . '/' . $dir;
            if (is_dir($full)) {
                $perms = @fileperms($full);
                if ($perms !== false && ($perms & 0x0002) !== 0) {
                    $worldWritable[] = $dir;
                }
            }
        }
        $findings[] = $this->finding(
            'filesystem.permissions',
            'filesystem',
            count($worldWritable) > 0 ? 'high' : 'info',
            count($worldWritable) > 0 ? 'fail' : 'pass',
            'Application directory permissions',
            count($worldWritable) > 0
                ? 'World-writable application directories detected: ' . implode(', ', $worldWritable)
                : 'Core application directories (src, web, bin) are not world-writable.',
            'Remove world-write permissions (`chmod o-w`) on application directories.',
        );

        // 15. Database schema & privileged accounts check
        $findings = array_merge($findings, $this->runDatabaseChecks($configArr));

        // 16. Custom Lab Assistant Chat / LLM integration safety
        $chatAllowPrivate = $this->getEnvString('ELABFTW_CHAT_ALLOW_PRIVATE_NETWORKS');
        $findings[] = $this->finding(
            'integrations.lab_assistant',
            'integrations',
            'info',
            'pass',
            'Lab Assistant Chat isolation & permissions',
            $chatAllowPrivate !== ''
                ? 'Lab Assistant Chat uses server-side CanSqlBuilder permission filtering and custom network policy.'
                : 'Lab Assistant Chat enforces per-user CanSqlBuilder read permissions and blocks cloud metadata IPs (169.254.169.254).',
            'Ensure LAN Ollama endpoints remain on a trusted internal network and never expose them directly to the public internet.',
        );

        // 17. Secret delivery & AWS IAM posture
        $dbIamAuth = $this->getEnvBool('DB_IAM_AUTH');
        $hasPlainAwsSecret = $this->isPlaintextEnv('ELAB_AWS_SECRET_KEY');
        $usesSecretFiles = $this->isSecretFileEnv('DB_PASSWORD')
            || $this->isSecretFileEnv('SECRET_KEY')
            || $this->isSecretFileEnv('ELAB_AWS_SECRET_KEY');
        if ($dbIamAuth && ($this->getEnvString('DB_CERT_PATH') === '' || $this->getEnvBool('USE_PERSISTENT_MYSQL_CONN'))) {
            $findings[] = $this->finding(
                'secrets.handling',
                'crypto',
                'medium',
                'warn',
                'Secrets & AWS IAM credential handling',
                'DB_IAM_AUTH=true is enabled, but DB_CERT_PATH is empty or USE_PERSISTENT_MYSQL_CONN=true (RDS IAM tokens require TLS and expire after 15 minutes).',
                'Set DB_CERT_PATH=/etc/ssl/cert.pem (or your RDS CA bundle) and USE_PERSISTENT_MYSQL_CONN=false.',
            );
        } elseif ($hasPlainAwsSecret) {
            $findings[] = $this->finding(
                'secrets.handling',
                'crypto',
                'medium',
                'warn',
                'Secrets & AWS IAM credential handling',
                'Static ELAB_AWS_SECRET_KEY is supplied as a plaintext environment variable.',
                'Prefer an AWS IAM Role (leave ELAB_AWS_* unset on EC2/ECS/EKS) or mount a Docker secret via ELAB_AWS_SECRET_KEY_FILE.',
            );
        } elseif ($usesSecretFiles || $dbIamAuth) {
            $findings[] = $this->finding(
                'secrets.handling',
                'crypto',
                'info',
                'pass',
                'Secrets & AWS IAM credential handling',
                'Credentials use Docker secret files (*_FILE) and/or AWS IAM authentication rather than plaintext compose variables.',
                'Keep secret files chmod 600 outside git and rotate credentials periodically.',
            );
        } else {
            $findings[] = $this->finding(
                'secrets.handling',
                'crypto',
                'info',
                'pass',
                'Secrets & AWS IAM credential handling',
                'No static plaintext AWS S3 secret key detected in environment variables.',
                'For hardened deployments, use containers/deploy-test/docker-compose.secrets.yml (*_FILE secrets) or AWS IAM Roles / DB_IAM_AUTH=true.',
            );
        }

        return $findings;
    }

    /**
     * @param array<string, mixed> $configArr
     * @return list<array<string, string>>
     */
    private function runDatabaseChecks(array $configArr): array
    {
        $findings = array();

        // Pending schema migrations
        try {
            $sqlDir = $this->rootDir . '/src/sql';
            $pendingCount = 0;
            if (is_dir($sqlDir)) {
                $sqlFs = FsTools::getFs($sqlDir);
                $migrations = new Migrations($sqlFs, useBuildInfo: !$this->getEnvBool('DEV_MODE'));
                $pendingCount = $migrations->getPendingCount();
            }
            $schema = (int) ($configArr['schema'] ?? SchemaVersionChecker::REQUIRED_SCHEMA);
            $schemaOutdated = $schema < SchemaVersionChecker::REQUIRED_SCHEMA || $pendingCount > 0;
            $findings[] = $this->finding(
                'database.migrations',
                'database',
                $schemaOutdated ? 'medium' : 'info',
                $schemaOutdated ? 'warn' : 'pass',
                'Database schema & migrations',
                $schemaOutdated
                    ? sprintf('Schema=%d (required %d), pending migrations=%d.', $schema, SchemaVersionChecker::REQUIRED_SCHEMA, $pendingCount)
                    : sprintf('Database schema (%d) and all UUID migrations are up to date.', $schema),
                'Run `bin/console db:update` (or restart with AUTO_DB_UPDATE=true) to apply pending migrations.',
            );
        } catch (Throwable $e) {
            $findings[] = $this->finding(
                'database.migrations',
                'database',
                'low',
                'warn',
                'Database schema & migrations',
                'Could not verify migration status: ' . $e->getMessage(),
                'Verify database connectivity and run `bin/console db:status`.',
            );
        }

        // Active Sysadmins & Sysadmins without MFA
        try {
            $db = $this->Db ?? Db::getConnection();
            $req = $db->prepare('SELECT COUNT(*) AS total, SUM(CASE WHEN mfa_secret IS NULL OR mfa_secret = "" THEN 1 ELSE 0 END) AS no_mfa FROM users WHERE is_sysadmin = 1 AND validated = 1');
            $db->execute($req);
            $row = $req->fetch(PDO::FETCH_ASSOC);
            $sysadminTotal = is_array($row) ? (int) ($row['total'] ?? 0) : 0;
            $sysadminNoMfa = is_array($row) ? (int) ($row['no_mfa'] ?? 0) : 0;

            if ($sysadminNoMfa > 0) {
                $findings[] = $this->finding(
                    'database.sysadmin_mfa',
                    'auth',
                    'medium',
                    'warn',
                    'Sysadmin account 2FA coverage',
                    sprintf('%d of %d active Sysadmin account(s) do not have 2FA configured.', $sysadminNoMfa, $sysadminTotal),
                    'Require all Sysadmin accounts to enable TOTP 2FA in their user control panel.',
                );
            } else {
                $findings[] = $this->finding(
                    'database.sysadmin_mfa',
                    'auth',
                    'info',
                    'pass',
                    'Sysadmin account 2FA coverage',
                    sprintf('All %d active Sysadmin account(s) have 2FA enabled.', $sysadminTotal),
                    'Keep 2FA enabled on all privileged accounts.',
                );
            }
        } catch (Throwable $e) {
            $findings[] = $this->finding(
                'database.sysadmin_mfa',
                'auth',
                'low',
                'warn',
                'Sysadmin account 2FA coverage',
                'Could not inspect Sysadmin accounts: ' . $e->getMessage(),
                'Verify database permissions and inspect Sysadmin users in Sysconfig → Users.',
            );
        }

        return $findings;
    }

    /**
     * Scan Composer and Yarn lockfiles, optionally querying Packagist + OSV.dev APIs.
     *
     * @return array<string, mixed>
     */
    private function runDependencyScan(bool $online, string $proxy): array
    {
        $composer = $this->parseComposerLock();
        $yarn = $this->parseYarnLock();

        $yarnRuntimeCount = 0;
        $yarnBuildCount = 0;
        foreach ($yarn['packages'] as $pkg) {
            if ($pkg['scope'] === 'runtime') {
                ++$yarnRuntimeCount;
            } else {
                ++$yarnBuildCount;
            }
        }

        $advisories = array();
        $errors = array();

        if ($online) {
            $packagistResult = $this->queryPackagistAdvisories($composer['runtime'], $composer['dev'], $proxy);
            $advisories = array_merge($advisories, $packagistResult['advisories']);
            $errors = array_merge($errors, $packagistResult['errors']);

            $osvResult = $this->queryOsvNpmAdvisories($yarn['packages'], $proxy);
            $advisories = array_merge($advisories, $osvResult['advisories']);
            $errors = array_merge($errors, $osvResult['errors']);

            usort($advisories, static function (array $a, array $b): int {
                $scopeA = $a['scope'] === 'runtime' ? 0 : 1;
                $scopeB = $b['scope'] === 'runtime' ? 0 : 1;
                if ($scopeA !== $scopeB) {
                    return $scopeA <=> $scopeB;
                }
                $rankA = self::SEVERITY_RANK[strtolower($a['severity'])] ?? 0;
                $rankB = self::SEVERITY_RANK[strtolower($b['severity'])] ?? 0;
                if ($rankA !== $rankB) {
                    return $rankB <=> $rankA;
                }
                return $a['package'] <=> $b['package'];
            });
        }

        $runtimeBySev = array('critical' => 0, 'high' => 0, 'medium' => 0, 'low' => 0, 'unknown' => 0);
        $buildBySev = array('critical' => 0, 'high' => 0, 'medium' => 0, 'low' => 0, 'unknown' => 0);
        foreach ($advisories as $adv) {
            $sev = self::normalizeSeverity($adv['severity']);
            if ($adv['scope'] === 'runtime') {
                ++$runtimeBySev[$sev];
            } else {
                ++$buildBySev[$sev];
            }
        }

        return array(
            'online_checked' => $online,
            'lockfiles' => array(
                'composer_lock' => array(
                    'present' => $composer['present'],
                    'runtime_packages' => count($composer['runtime']),
                    'dev_packages' => count($composer['dev']),
                ),
                'yarn_lock' => array(
                    'present' => $yarn['present'],
                    'runtime_packages' => $yarnRuntimeCount,
                    'build_packages' => $yarnBuildCount,
                ),
            ),
            'summary' => array(
                'total_advisories' => count($advisories),
                'runtime_total' => count(array_filter($advisories, static fn(array $a): bool => $a['scope'] === 'runtime')),
                'build_or_dev_total' => count(array_filter($advisories, static fn(array $a): bool => $a['scope'] !== 'runtime')),
                'runtime_by_severity' => $runtimeBySev,
                'build_or_dev_by_severity' => $buildBySev,
            ),
            'errors' => $errors,
            'advisories' => $advisories,
        );
    }

    /**
     * @param list<array{name: string, version: string}> $runtimePkgs
     * @param list<array{name: string, version: string}> $devPkgs
     * @return array{advisories: list<array<string, string>>, errors: list<string>}
     */
    private function queryPackagistAdvisories(array $runtimePkgs, array $devPkgs, string $proxy): array
    {
        $advisories = array();
        $errors = array();

        $all = array();
        foreach ($runtimePkgs as $p) {
            $all[$p['name']] = array('version' => $p['version'], 'scope' => 'runtime');
        }
        foreach ($devPkgs as $p) {
            if (!isset($all[$p['name']])) {
                $all[$p['name']] = array('version' => $p['version'], 'scope' => 'dev');
            }
        }
        if (count($all) === 0) {
            return array('advisories' => $advisories, 'errors' => $errors);
        }

        $options = array(
            'headers' => array(
                'Content-Type' => 'application/x-www-form-urlencoded',
                'Accept' => 'application/json',
            ),
            'body' => http_build_query(array('packages' => array_keys($all))),
        );
        if ($proxy !== '') {
            $options['proxy'] = $proxy;
        }

        try {
            $response = $this->httpClient->request('POST', self::PACKAGIST_ADVISORIES_URL, $options);
            if ($response->getStatusCode() !== 200) {
                $errors[] = sprintf('Packagist advisory API returned HTTP %d.', $response->getStatusCode());
                return array('advisories' => $advisories, 'errors' => $errors);
            }
            $data = json_decode((string) $response->getBody(), true);
            if (!is_array($data) || !is_array($data['advisories'] ?? null)) {
                return array('advisories' => $advisories, 'errors' => $errors);
            }

            foreach ($data['advisories'] as $pkgName => $pkgAdvisories) {
                if (!is_string($pkgName) || !isset($all[$pkgName]) || !is_array($pkgAdvisories)) {
                    continue;
                }
                $installedVer = $all[$pkgName]['version'];
                $scope = $all[$pkgName]['scope'];
                foreach ($pkgAdvisories as $adv) {
                    if (!is_array($adv)) {
                        continue;
                    }
                    $affected = (string) ($adv['affectedVersions'] ?? '');
                    if (!self::versionMatchesConstraint($installedVer, $affected)) {
                        continue;
                    }
                    $advisories[] = array(
                        'ecosystem' => 'Packagist',
                        'scope' => $scope,
                        'package' => $pkgName,
                        'installed_version' => $installedVer,
                        'id' => (string) ($adv['cve'] ?: ($adv['advisoryId'] ?? 'PKSA')),
                        'severity' => self::normalizeSeverity((string) ($adv['severity'] ?? 'unknown')),
                        'title' => (string) ($adv['title'] ?? 'Security advisory'),
                        'affected_versions' => $affected,
                        'url' => (string) ($adv['link'] ?? ''),
                    );
                }
            }
        } catch (Throwable $e) {
            $errors[] = 'Packagist advisory lookup failed: ' . $e->getMessage();
        }

        return array('advisories' => $advisories, 'errors' => $errors);
    }

    /**
     * @param list<array{name: string, version: string, scope: string}> $yarnPkgs
     * @return array{advisories: list<array<string, string>>, errors: list<string>}
     */
    private function queryOsvNpmAdvisories(array $yarnPkgs, string $proxy): array
    {
        $advisories = array();
        $errors = array();
        if (count($yarnPkgs) === 0) {
            return array('advisories' => $advisories, 'errors' => $errors);
        }

        $hits = array();
        $uniqueVulnIds = array();

        foreach (array_chunk($yarnPkgs, 500) as $chunk) {
            $queries = array();
            foreach ($chunk as $pkg) {
                $queries[] = array(
                    'package' => array('ecosystem' => 'npm', 'name' => $pkg['name']),
                    'version' => $pkg['version'],
                );
            }
            $options = array(
                'headers' => array(
                    'Content-Type' => 'application/json',
                    'Accept' => 'application/json',
                ),
                'body' => json_encode(array('queries' => $queries), JSON_THROW_ON_ERROR),
            );
            if ($proxy !== '') {
                $options['proxy'] = $proxy;
            }

            try {
                $response = $this->httpClient->request('POST', self::OSV_QUERYBATCH_URL, $options);
                if ($response->getStatusCode() !== 200) {
                    $errors[] = sprintf('OSV.dev batch API returned HTTP %d.', $response->getStatusCode());
                    continue;
                }
                $decoded = json_decode((string) $response->getBody(), true);
                if (!is_array($decoded) || !is_array($decoded['results'] ?? null)) {
                    continue;
                }
                foreach ($chunk as $idx => $pkg) {
                    $result = $decoded['results'][$idx] ?? null;
                    if (!is_array($result) || !is_array($result['vulns'] ?? null)) {
                        continue;
                    }
                    foreach ($result['vulns'] as $vuln) {
                        if (!is_array($vuln) || !is_string($vuln['id'] ?? null)) {
                            continue;
                        }
                        $id = $vuln['id'];
                        $hits[] = array(
                            'pkg' => $pkg,
                            'id' => $id,
                        );
                        $uniqueVulnIds[$id] = true;
                    }
                }
            } catch (Throwable $e) {
                $errors[] = 'OSV.dev npm lookup failed: ' . $e->getMessage();
            }
        }

        // Fetch advisory metadata concurrently (prioritizing runtime packages first)
        $orderedIds = array();
        foreach ($hits as $hit) {
            if ($hit['pkg']['scope'] === 'runtime') {
                $orderedIds[$hit['id']] = true;
            }
        }
        foreach (array_keys($uniqueVulnIds) as $id) {
            $orderedIds[$id] = true;
        }
        $idsToFetch = array_slice(array_keys($orderedIds), 0, self::OSV_MAX_DETAIL_LOOKUPS);
        $details = $this->fetchOsvVulnDetails($idsToFetch, $proxy);

        foreach ($hits as $hit) {
            $id = $hit['id'];
            $pkg = $hit['pkg'];
            $meta = $details[$id] ?? array(
                'severity' => 'unknown',
                'summary' => 'Advisory ' . $id,
                'url' => 'https://osv.dev/vulnerability/' . $id,
            );
            $advisories[] = array(
                'ecosystem' => 'npm',
                'scope' => $pkg['scope'],
                'package' => $pkg['name'],
                'installed_version' => $pkg['version'],
                'id' => $id,
                'severity' => $meta['severity'],
                'title' => $meta['summary'],
                'affected_versions' => '',
                'url' => $meta['url'],
            );
        }

        return array('advisories' => $advisories, 'errors' => $errors);
    }

    /**
     * @param list<string> $vulnIds
     * @return array<string, array{severity: string, summary: string, url: string}>
     */
    private function fetchOsvVulnDetails(array $vulnIds, string $proxy): array
    {
        $details = array();
        if (count($vulnIds) === 0 || !$this->httpClient instanceof Client) {
            return $details;
        }

        $requests = array();
        foreach ($vulnIds as $id) {
            $requests[$id] = new Psr7Request('GET', self::OSV_VULN_URL_PREFIX . $id, array('Accept' => 'application/json'));
        }

        $poolOptions = array(
            'concurrency' => 10,
            'options' => $proxy !== '' ? array('proxy' => $proxy) : array(),
            'fulfilled' => static function (ResponseInterface $response, string $id) use (&$details): void {
                if ($response->getStatusCode() !== 200) {
                    return;
                }
                $decoded = json_decode((string) $response->getBody(), true);
                if (!is_array($decoded)) {
                    return;
                }
                $severity = 'unknown';
                if (is_array($decoded['database_specific'] ?? null) && is_string($decoded['database_specific']['severity'] ?? null)) {
                    $severity = self::normalizeSeverity($decoded['database_specific']['severity']);
                }
                $summary = is_string($decoded['summary'] ?? null) && $decoded['summary'] !== ''
                    ? $decoded['summary']
                    : 'Advisory ' . $id;
                $url = 'https://osv.dev/vulnerability/' . $id;
                if (is_array($decoded['references'] ?? null)) {
                    foreach ($decoded['references'] as $ref) {
                        if (is_array($ref) && ($ref['type'] ?? '') === 'ADVISORY' && is_string($ref['url'] ?? null)) {
                            $url = $ref['url'];
                            break;
                        }
                    }
                }
                $details[$id] = array(
                    'severity' => $severity,
                    'summary' => $summary,
                    'url' => $url,
                );
            },
            'rejected' => static function (): void {
                // ignore individual OSV metadata fetch failures; fallback URL/ID still reported
            },
        );

        try {
            $pool = new Pool($this->httpClient, $requests, $poolOptions);
            $pool->promise()->wait();
        } catch (Throwable) {
            // graceful fallback to ID-only metadata
        }

        return $details;
    }

    /**
     * @param list<array<string, string>> $posture
     * @return array<string, int>
     */
    private function summarizePosture(array $posture): array
    {
        $summary = array(
            'total' => count($posture),
            'pass' => 0,
            'warn' => 0,
            'fail' => 0,
            'critical_fail' => 0,
            'high_fail' => 0,
        );
        foreach ($posture as $item) {
            $status = $item['status'];
            if (isset($summary[$status])) {
                ++$summary[$status];
            }
            if ($status === 'fail') {
                if ($item['severity'] === 'critical') {
                    ++$summary['critical_fail'];
                } elseif ($item['severity'] === 'high') {
                    ++$summary['high_fail'];
                }
            }
        }
        return $summary;
    }

    /**
     * Compute a 0-100 posture score (penalizing posture failures/warnings and runtime CVEs).
     *
     * @param list<array<string, string>> $posture
     * @param list<array<string, string>> $advisories
     */
    private function computeScore(array $posture, array $advisories): int
    {
        $score = 100;
        foreach ($posture as $item) {
            if ($item['status'] === 'fail') {
                $score -= match ($item['severity']) {
                    'critical' => 25,
                    'high' => 15,
                    'medium' => 8,
                    default => 4,
                };
            } elseif ($item['status'] === 'warn') {
                $score -= match ($item['severity']) {
                    'high' => 8,
                    'medium' => 5,
                    default => 2,
                };
            }
        }
        foreach ($advisories as $adv) {
            if ($adv['scope'] !== 'runtime') {
                continue;
            }
            $score -= match ($adv['severity']) {
                'critical' => 15,
                'high' => 8,
                'medium' => 3,
                default => 1,
            };
        }
        return $score < 0 ? 0 : $score;
    }

    /**
     * @return array<string, string>
     */
    private function finding(
        string $id,
        string $category,
        string $severity,
        string $status,
        string $title,
        string $summary,
        string $remediation,
    ): array {
        return array(
            'id' => $id,
            'category' => $category,
            'severity' => self::normalizeSeverity($severity),
            'status' => $status,
            'title' => $title,
            'summary' => $summary,
            'remediation' => $remediation,
        );
    }

    private static function normalizeSeverity(string $severity): string
    {
        $lower = strtolower(trim($severity));
        return match ($lower) {
            'critical' => 'critical',
            'high' => 'high',
            'moderate', 'medium' => 'medium',
            'low' => 'low',
            'info' => 'info',
            default => 'unknown',
        };
    }

    private function isIniTruthy(string $value): bool
    {
        $lower = strtolower(trim($value));
        if ($lower === '' || $lower === '0' || $lower === 'off' || $lower === 'false' || $lower === 'no' || $lower === 'none') {
            return false;
        }
        if (is_numeric($lower)) {
            return (int) $lower !== 0;
        }
        return true;
    }
}
