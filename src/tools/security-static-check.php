<?php

/**
 * Lightweight static security and secret scanner for eLabFTW custom fork.
 *
 * Usage:
 *   php src/tools/security-static-check.php [--all] [--json]
 *
 * By default scans custom fork PHP/TS/Svelte files for dangerous code patterns
 * and scans the entire repository (excluding vendor/tests fixtures) for leaked
 * secrets and private keys. Pass --all to scan all upstream PHP/TS files too.
 *
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Tools;

use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use SplFileInfo;

use function array_filter;
use function array_values;
use function count;
use function dirname;
use function file_get_contents;
use function fwrite;
use function in_array;
use function is_dir;
use function is_file;
use function is_string;
use function json_encode;
use function ltrim;
use function preg_match;
use function preg_split;
use function sprintf;
use function str_contains;
use function str_ends_with;
use function str_replace;
use function str_starts_with;
use function strlen;
use function strtoupper;
use function substr;
use function is_array;

use const JSON_PRETTY_PRINT;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;
use const STDERR;
use const STDOUT;

$args = $argv ?? array();
$scanAll = in_array('--all', $args, true);
$asJson = in_array('--json', $args, true);
$rootDir = dirname(__DIR__, 2);

/**
 * Custom fork PHP/TS/Svelte files scanned by default for code-level sinks.
 */
$customCodePaths = array(
    'src/Commands/SecurityAudit.php',
    'src/Controllers/GraphController.php',
    'src/Controllers/HelpController.php',
    'src/Controllers/MaterialsController.php',
    'src/Controllers/SwitchTeamController.php',
    'src/Models/Chat.php',
    'src/Models/Folders.php',
    'src/Models/Graph.php',
    'src/Models/SecurityAudit.php',
    'src/Services/MaterialsCalculator.php',
    'src/Services/SecurityAuditService.php',
    'src/ts/components/FloatingChat.svelte',
    'src/ts/components/DataPlotter.svelte',
    'src/ts/components/FolderBar.svelte',
    'src/ts/components/GraphInspector.svelte',
    'src/ts/components/MaterialsWorkbench.svelte',
    'src/ts/components/RelationGraph.svelte',
    'src/ts/components/SecurityAuditPanel.svelte',
    'src/ts/components/SidebarFolderTree.svelte',
    'src/ts/components/TeamSwitcherPane.svelte',
    'src/ts/crystal-parser.ts',
    'src/ts/dashboard.ts',
    'src/ts/data-plotter-utils.ts',
    'src/ts/data-plotter.ts',
    'src/ts/graph.ts',
    'src/ts/instrument-parsers.ts',
    'src/ts/materials-calc.ts',
    'src/ts/materials.ts',
    'src/ts/security-audit.ts',
    'src/ts/sidebar-folders.ts',
    'src/ts/team-switcher.ts',
    'web/app/controllers/SwitchTeamController.php',
    'web/graph.php',
    'web/help.php',
    'web/materials.php',
);

$secretAllowlistPaths = array(
    'containers/elabdev/docker-compose.yml',
    'containers/elabtmp/docker-compose.yml',
    'src/Services/SecurityAuditService.php',
    'src/tools/security-static-check.php',
);

$findings = array();

$addFinding = static function (
    string $severity,
    string $rule,
    string $file,
    int $line,
    string $message,
) use (&$findings): void {
    $findings[] = array(
        'severity' => $severity,
        'rule' => $rule,
        'file' => $file,
        'line' => $line,
        'message' => $message,
    );
};

// 1. Collect files to scan for code sinks
$codeFiles = array();
if ($scanAll) {
    foreach (array('src', 'web') as $dir) {
        $fullDir = $rootDir . '/' . $dir;
        if (!is_dir($fullDir)) {
            continue;
        }
        $it = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($fullDir));
        /** @var SplFileInfo $item */
        foreach ($it as $item) {
            if (!$item->isFile()) {
                continue;
            }
            $rel = ltrim(str_replace('\\', '/', substr($item->getPathname(), strlen($rootDir))), '/');
            if (
                str_starts_with($rel, 'web/assets/')
                || str_starts_with($rel, 'src/ts/langs/')
                || $rel === 'src/Services/AdvancedSearchQuery/Grammar/Parser.php'
                || $rel === 'src/tools/security-static-check.php'
            ) {
                continue;
            }
            if (str_ends_with($rel, '.php') || str_ends_with($rel, '.ts') || str_ends_with($rel, '.svelte') || str_ends_with($rel, '.jsx')) {
                $codeFiles[] = $rel;
            }
        }
    }
} else {
    foreach ($customCodePaths as $rel) {
        if (is_file($rootDir . '/' . $rel)) {
            $codeFiles[] = $rel;
        }
    }
}

// 2. Scan PHP / TS / Svelte files for dangerous sinks
$phpRules = array(
    array(
        'id' => 'php.dangerous_exec',
        'severity' => 'high',
        'regex' => '/\b(eval|unserialize|shell_exec|passthru|system|proc_open|popen|extract)\s*\(/',
        'message' => 'Dangerous PHP execution/deserialization call detected.',
    ),
    array(
        'id' => 'php.tls_disabled',
        'severity' => 'high',
        'regex' => '/(?:CURLOPT_SSL_VERIFYPEER\s*[,=]\s*(?:false|0)|[\'"]verify[\'"]\s*=>\s*false)/i',
        'message' => 'Outbound TLS certificate verification appears disabled.',
    ),
    array(
        'id' => 'php.superglobal_direct',
        'severity' => 'medium',
        'regex' => '/\$_(GET|POST|REQUEST|COOKIE)\s*\[/',
        'message' => 'Direct superglobal access instead of Symfony Request + Guard.',
    ),
);

$jsRules = array(
    array(
        'id' => 'js.dangerous_eval',
        'severity' => 'high',
        'regex' => '/\b(?:eval\s*\(|new\s+Function\s*\()/',
        'message' => 'Dynamic JavaScript code execution (eval / new Function) detected.',
    ),
    array(
        'id' => 'js.unsanitized_svelte_html',
        'severity' => 'high',
        'regex' => '/\{@html\s+(?![^}]*(?:DOMPurify\.sanitize|sanitize|renderMarkdown|escapeHtml))[^}]+\}/',
        'message' => 'Svelte {@html ...} used without an explicit sanitizer call.',
    ),
    array(
        'id' => 'js.inner_html_assign',
        'severity' => 'medium',
        'regex' => '/\.innerHTML\s*=\s*(?!\s*[\'"`]\s*[\'"`])/',
        'message' => 'Direct non-empty .innerHTML assignment detected (prefer DOM APIs or DOMPurify).',
    ),
);

foreach ($codeFiles as $rel) {
    $raw = @file_get_contents($rootDir . '/' . $rel);
    if (!is_string($raw)) {
        continue;
    }
    $lines = preg_split('/\R/', $raw);
    if (!is_array($lines)) {
        continue;
    }
    $isPhp = str_ends_with($rel, '.php');
    $rules = $isPhp ? $phpRules : $jsRules;

    foreach ($lines as $idx => $line) {
        $trimmed = ltrim($line);
        if (str_starts_with($trimmed, '//') || str_starts_with($trimmed, '*') || str_starts_with($trimmed, '#')) {
            continue;
        }
        if (str_contains($line, 'security-check-ignore')) {
            continue;
        }
        foreach ($rules as $rule) {
            if (preg_match($rule['regex'], $line) === 1) {
                $addFinding($rule['severity'], $rule['id'], $rel, $idx + 1, $rule['message']);
            }
        }
    }
}

// 3. Scan tracked/repo text files for leaked secrets & private keys
$secretRules = array(
    array(
        'id' => 'secret.private_key',
        'severity' => 'critical',
        'regex' => '/-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----/',
        'message' => 'Private key material detected in repository file.',
    ),
    array(
        'id' => 'secret.github_token',
        'severity' => 'critical',
        'regex' => '/\b(?:ghp_[A-Za-z0-9]{36}|gho_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{22,})\b/',
        'message' => 'Possible GitHub personal access token detected.',
    ),
    array(
        'id' => 'secret.aws_key',
        'severity' => 'critical',
        'regex' => '/\bAKIA[0-9A-Z]{16}\b/',
        'message' => 'Possible AWS Access Key ID detected.',
    ),
    array(
        'id' => 'secret.openai_key',
        'severity' => 'critical',
        'regex' => '/\bsk-(?:proj-)?[A-Za-z0-9_-]{32,}\b/',
        'message' => 'Possible OpenAI/LLM API key detected.',
    ),
    array(
        'id' => 'secret.defuse_secret_key',
        'severity' => 'high',
        'regex' => '/SECRET_KEY\s*=\s*def00000[0-9a-f]{64,}/i',
        'message' => 'Hardcoded Defuse SECRET_KEY value detected.',
    ),
);

$secretDirs = array('src', 'web', 'bin', 'containers', 'apidoc');
foreach ($secretDirs as $dir) {
    $fullDir = $rootDir . '/' . $dir;
    if (!is_dir($fullDir)) {
        continue;
    }
    $it = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($fullDir));
    /** @var SplFileInfo $item */
    foreach ($it as $item) {
        if (!$item->isFile()) {
            continue;
        }
        $rel = ltrim(str_replace('\\', '/', substr($item->getPathname(), strlen($rootDir))), '/');
        if (
            in_array($rel, $secretAllowlistPaths, true)
            || str_starts_with($rel, 'web/assets/')
            || str_starts_with($rel, 'containers/deploy-test/data/')
            || $rel === 'containers/deploy-test/.env'
            || $rel === 'containers/elabdev/env.local'
            || $item->getSize() > 512 * 1024
        ) {
            continue;
        }
        $raw = @file_get_contents($item->getPathname());
        if (!is_string($raw) || str_contains($raw, "\0")) {
            continue;
        }
        $lines = preg_split('/\R/', $raw);
        if (!is_array($lines)) {
            continue;
        }
        foreach ($lines as $idx => $line) {
            foreach ($secretRules as $rule) {
                if (preg_match($rule['regex'], $line) === 1) {
                    $addFinding($rule['severity'], $rule['id'], $rel, $idx + 1, $rule['message']);
                }
            }
        }
    }
}

$highOrCritical = array_values(array_filter(
    $findings,
    static fn(array $f): bool => in_array($f['severity'], array('critical', 'high'), true),
));

if ($asJson) {
    fwrite(STDOUT, json_encode(array(
        'scanned_code_files' => count($codeFiles),
        'total_findings' => count($findings),
        'high_or_critical' => count($highOrCritical),
        'findings' => $findings,
    ), JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n");
} else {
    fwrite(STDOUT, sprintf(
        "Static Security Check: scanned %d code files, %d findings (%d critical/high)\n",
        count($codeFiles),
        count($findings),
        count($highOrCritical),
    ));
    foreach ($findings as $f) {
        fwrite(STDOUT, sprintf(
            "  [%-8s] %-26s %s:%d — %s\n",
            strtoupper($f['severity']),
            $f['rule'],
            $f['file'],
            $f['line'],
            $f['message'],
        ));
    }
}

if (count($highOrCritical) > 0) {
    fwrite(STDERR, sprintf("Failed: %d critical/high static security finding(s).\n", count($highOrCritical)));
    exit(1);
}

exit(0);
