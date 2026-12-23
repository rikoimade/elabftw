<?php

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Commands;

use Elabftw\Services\SecurityAuditService;
use Override;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;

use function count;
use function is_array;
use function json_encode;
use function sprintf;
use function strtoupper;

use const JSON_PRETTY_PRINT;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;

/**
 * Run the built-in self vulnerability & security posture scanner.
 */
#[AsCommand(name: 'security:audit')]
final class SecurityAudit extends Command
{
    public function __construct(private readonly ?SecurityAuditService $auditService = null)
    {
        parent::__construct();
    }

    #[Override]
    protected function configure(): void
    {
        $this->setDescription('Run the built-in security posture and dependency CVE audit')
            ->setHelp('Inspects runtime configuration, PHP/auth/TLS hardening, database state, and optionally queries Packagist + OSV.dev for known dependency vulnerabilities.')
            ->addOption('offline', null, InputOption::VALUE_NONE, 'Skip online Packagist/OSV.dev dependency CVE checks')
            ->addOption('json', null, InputOption::VALUE_NONE, 'Output full audit report as JSON')
            ->addOption('include-build', null, InputOption::VALUE_NONE, 'Include build-only JS and dev PHP advisories in text output and threshold evaluation')
            ->addOption('fail-on', null, InputOption::VALUE_REQUIRED, 'Exit non-zero if a failed posture check or advisory meets severity threshold (none|critical|high|medium|low)', 'none');
    }

    #[Override]
    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $offline = (bool) $input->getOption('offline');
        $asJson = (bool) $input->getOption('json');
        $includeBuild = (bool) $input->getOption('include-build');
        $failOn = (string) $input->getOption('fail-on');

        $service = $this->auditService ?? new SecurityAuditService();
        $report = $service->runAudit(online: !$offline);

        if ($asJson) {
            $output->writeln(json_encode($report, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR));
        } else {
            $this->renderText($report, $includeBuild, $output);
        }

        if (SecurityAuditService::exceedsThreshold($report, $failOn, $includeBuild)) {
            return Command::FAILURE;
        }
        return Command::SUCCESS;
    }

    /**
     * @param array<string, mixed> $report
     */
    private function renderText(array $report, bool $includeBuild, OutputInterface $output): void
    {
        $output->writeln(sprintf(
            '<info>eLabFTW Self Security Audit</info> — version %s (PHP %s) | Score: <comment>%d/100</comment>',
            (string) ($report['version'] ?? 'unknown'),
            (string) ($report['php_version'] ?? ''),
            (int) ($report['score'] ?? 0),
        ));
        $output->writeln('');

        $posture = is_array($report['posture'] ?? null) ? $report['posture'] : array();
        $output->writeln('<info>Runtime & Configuration Posture</info>');
        $output->writeln('-------------------------------');
        foreach ($posture as $finding) {
            if (!is_array($finding)) {
                continue;
            }
            $status = (string) ($finding['status'] ?? 'pass');
            $severity = strtoupper((string) ($finding['severity'] ?? 'info'));
            $tag = match ($status) {
                'fail' => '<error>FAIL</error>',
                'warn' => '<comment>WARN</comment>',
                default => '<info>PASS</info>',
            };
            $output->writeln(sprintf(' [%s] [%-8s] %s — %s', $tag, $severity, (string) ($finding['title'] ?? ''), (string) ($finding['summary'] ?? '')));
            if ($status !== 'pass' && !empty($finding['remediation'])) {
                $output->writeln(sprintf('                 Fix: %s', (string) $finding['remediation']));
            }
        }

        $deps = is_array($report['dependencies'] ?? null) ? $report['dependencies'] : array();
        $lockfiles = is_array($deps['lockfiles'] ?? null) ? $deps['lockfiles'] : array();
        $composerLock = is_array($lockfiles['composer_lock'] ?? null) ? $lockfiles['composer_lock'] : array();
        $yarnLock = is_array($lockfiles['yarn_lock'] ?? null) ? $lockfiles['yarn_lock'] : array();
        $depSummary = is_array($deps['summary'] ?? null) ? $deps['summary'] : array();

        $output->writeln('');
        $output->writeln('<info>Dependency CVE Audit</info>');
        $output->writeln('--------------------');
        $output->writeln(sprintf(
            ' composer.lock: %s (%d runtime, %d dev) | yarn.lock: %s (%d runtime, %d build)',
            !empty($composerLock['present']) ? 'present' : 'missing',
            (int) ($composerLock['runtime_packages'] ?? 0),
            (int) ($composerLock['dev_packages'] ?? 0),
            !empty($yarnLock['present']) ? 'present' : 'missing',
            (int) ($yarnLock['runtime_packages'] ?? 0),
            (int) ($yarnLock['build_packages'] ?? 0),
        ));

        if (empty($deps['online_checked'])) {
            $output->writeln(' Online CVE lookup skipped (--offline). Re-run without --offline to query Packagist & OSV.dev.');
            return;
        }

        $rawErrors = $deps['errors'] ?? null;
        $errors = is_array($rawErrors) ? $rawErrors : array();
        foreach ($errors as $err) {
            $output->writeln(sprintf(' <comment>Warning:</comment> %s', (string) $err));
        }

        $runtimeTotal = (int) ($depSummary['runtime_total'] ?? 0);
        $buildTotal = (int) ($depSummary['build_or_dev_total'] ?? 0);
        $output->writeln(sprintf(' Advisories found: %d runtime, %d build/dev-only', $runtimeTotal, $buildTotal));

        $rawAdvisories = $deps['advisories'] ?? null;
        $advisories = is_array($rawAdvisories) ? $rawAdvisories : array();
        $shown = 0;
        foreach ($advisories as $adv) {
            if (!is_array($adv)) {
                continue;
            }
            $scope = (string) ($adv['scope'] ?? 'build');
            if (!$includeBuild && $scope !== 'runtime') {
                continue;
            }
            ++$shown;
            $sev = strtoupper((string) ($adv['severity'] ?? 'unknown'));
            $output->writeln(sprintf(
                '  - [%-8s] [%-7s] %s %s@%s (%s): %s',
                $sev,
                $scope,
                (string) ($adv['ecosystem'] ?? ''),
                (string) ($adv['package'] ?? ''),
                (string) ($adv['installed_version'] ?? ''),
                (string) ($adv['id'] ?? ''),
                (string) ($adv['title'] ?? ''),
            ));
        }

        if ($shown === 0 && count($errors) === 0) {
            $output->writeln(' <info>No matching advisories in selected scope.</info>');
        } elseif (!$includeBuild && $buildTotal > 0) {
            $output->writeln(' (Use --include-build to list build-only/dev advisories.)');
        }
    }
}
