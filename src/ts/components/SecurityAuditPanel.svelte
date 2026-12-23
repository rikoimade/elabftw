<!--
  @author Riko / Custom eLabFTW Fork
  @license AGPL-3.0
  @package elabftw
-->
<script lang='ts'>
  import { ApiC } from '../api';
  import i18next from '../i18n';

  interface PostureFinding {
    id: string;
    category: string;
    severity: 'critical' | 'high' | 'medium' | 'low' | 'info' | 'unknown';
    status: 'pass' | 'warn' | 'fail';
    title: string;
    summary: string;
    remediation: string;
  }

  interface DependencyAdvisory {
    ecosystem: string;
    scope: 'runtime' | 'build' | 'dev';
    package: string;
    installed_version: string;
    id: string;
    severity: 'critical' | 'high' | 'medium' | 'low' | 'info' | 'unknown';
    title: string;
    affected_versions: string;
    url: string;
  }

  interface LockfileInfo {
    present: boolean;
    runtime_packages: number;
    dev_packages?: number;
    build_packages?: number;
  }

  interface AuditReport {
    generated_at: string;
    version: string;
    php_version: string;
    online_cve_checked: boolean;
    score: number;
    summary: {
      posture: {
        total: number;
        pass: number;
        warn: number;
        fail: number;
        critical_fail: number;
        high_fail: number;
      };
      dependencies: {
        total_advisories: number;
        runtime_total: number;
        build_or_dev_total: number;
        runtime_by_severity: Record<string, number>;
        build_or_dev_by_severity: Record<string, number>;
      };
    };
    posture: PostureFinding[];
    dependencies: {
      online_checked: boolean;
      lockfiles: {
        composer_lock: LockfileInfo;
        yarn_lock: LockfileInfo;
      };
      summary: {
        total_advisories: number;
        runtime_total: number;
        build_or_dev_total: number;
      };
      errors: string[];
      advisories: DependencyAdvisory[];
    };
  }

  let report = $state<AuditReport | null>(null);
  let loading = $state(false);
  let errorMsg = $state('');
  let includeOnlineCve = $state(false);
  let postureFilter = $state<'all' | 'issues'>('all');
  let depScopeFilter = $state<'runtime' | 'all'>('runtime');

  const statusOrder: Record<string, number> = { fail: 0, warn: 1, pass: 2 };
  const sevOrder: Record<string, number> = { critical: 0, high: 1, medium: 2, low: 3, info: 4, unknown: 5 };

  let visiblePosture = $derived.by(() => {
    if (!report) return [];
    const items = postureFilter === 'issues'
      ? report.posture.filter(f => f.status !== 'pass')
      : [...report.posture];
    return items.sort((a, b) => {
      const sDiff = (statusOrder[a.status] ?? 9) - (statusOrder[b.status] ?? 9);
      if (sDiff !== 0) return sDiff;
      return (sevOrder[a.severity] ?? 9) - (sevOrder[b.severity] ?? 9);
    });
  });

  let visibleAdvisories = $derived.by(() => {
    if (!report) return [];
    return report.dependencies.advisories.filter(a =>
      depScopeFilter === 'all' ? true : a.scope === 'runtime',
    );
  });

  let scoreTone = $derived.by(() => {
    if (!report) return 'neutral';
    if (report.score >= 85) return 'good';
    if (report.score >= 60) return 'warn';
    return 'bad';
  });

  async function runAudit(): Promise<void> {
    loading = true;
    errorMsg = '';
    try {
      const endpoint = includeOnlineCve ? 'security_audit?online=1' : 'security_audit';
      report = (await ApiC.getJson(endpoint)) as AuditReport;
    } catch (err) {
      errorMsg = err instanceof Error ? err.message : i18next.t('error');
    } finally {
      loading = false;
    }
  }

  function downloadJson(): void {
    if (!report) return;
    const blob = new Blob([JSON.stringify(report, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `elabftw-security-audit-${report.generated_at.slice(0, 10)}.json`;
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
  }
</script>

<div class='security-audit'>
  <div class='security-audit-toolbar'>
    <div class='security-audit-actions'>
      <button
        type='button'
        class='btn btn-primary security-audit-btn'
        disabled={loading}
        onclick={runAudit}
      >
        <i class={loading ? 'fas fa-spinner fa-spin' : 'fas fa-shield-halved'} aria-hidden='true'></i>
        <span>{loading ? i18next.t('security-audit-running') : i18next.t('security-audit-run')}</span>
      </button>

      {#if report}
        <button
          type='button'
          class='btn btn-secondary security-audit-btn'
          onclick={downloadJson}
        >
          <i class='fas fa-download' aria-hidden='true'></i>
          <span>{i18next.t('security-audit-download')}</span>
        </button>
      {/if}
    </div>

    <label class='security-audit-toggle'>
      <input type='checkbox' bind:checked={includeOnlineCve} disabled={loading} />
      <span>{i18next.t('security-audit-online-toggle')}</span>
    </label>
  </div>

  {#if errorMsg}
    <div class='alert alert-danger mt-3' role='alert'>{errorMsg}</div>
  {/if}

  {#if !report && !loading}
    <div class='security-audit-empty'>
      <p>{i18next.t('security-audit-intro')}</p>
    </div>
  {/if}

  {#if report}
    <div class='security-audit-meta'>
      <span><strong>{i18next.t('security-audit-version')}:</strong> {report.version}</span>
      <span><strong>PHP:</strong> {report.php_version}</span>
      <span><strong>{i18next.t('security-audit-generated')}:</strong> {new Date(report.generated_at).toLocaleString()}</span>
    </div>

    <div class='security-audit-cards'>
      <div class='security-audit-card security-audit-card--{scoreTone}'>
        <div class='security-audit-card-label'>{i18next.t('security-audit-score')}</div>
        <div class='security-audit-card-value'>{report.score}<span>/100</span></div>
      </div>

      <div class='security-audit-card'>
        <div class='security-audit-card-label'>{i18next.t('security-audit-posture')}</div>
        <div class='security-audit-card-breakdown'>
          <span class='sa-badge sa-badge--fail'>{report.summary.posture.fail} fail</span>
          <span class='sa-badge sa-badge--warn'>{report.summary.posture.warn} warn</span>
          <span class='sa-badge sa-badge--pass'>{report.summary.posture.pass} pass</span>
        </div>
      </div>

      <div class='security-audit-card'>
        <div class='security-audit-card-label'>{i18next.t('security-audit-runtime-cves')}</div>
        <div class='security-audit-card-value'>
          {report.online_cve_checked ? report.summary.dependencies.runtime_total : '—'}
        </div>
        <div class='security-audit-card-sub'>
          {report.online_cve_checked
            ? `${report.summary.dependencies.build_or_dev_total} build/dev`
            : i18next.t('security-audit-offline-note')}
        </div>
      </div>
    </div>

    <section class='security-audit-section'>
      <div class='security-audit-section-header'>
        <h3>{i18next.t('security-audit-posture-heading')}</h3>
        <div class='security-audit-filters'>
          <button
            type='button'
            class='btn btn-sm'
            class:btn-primary={postureFilter === 'all'}
            class:btn-secondary={postureFilter !== 'all'}
            onclick={() => { postureFilter = 'all'; }}
          >
            {i18next.t('security-audit-filter-all')} ({report.posture.length})
          </button>
          <button
            type='button'
            class='btn btn-sm'
            class:btn-primary={postureFilter === 'issues'}
            class:btn-secondary={postureFilter !== 'issues'}
            onclick={() => { postureFilter = 'issues'; }}
          >
            {i18next.t('security-audit-filter-issues')} ({report.summary.posture.fail + report.summary.posture.warn})
          </button>
        </div>
      </div>

      <div class='security-audit-list'>
        {#each visiblePosture as finding (finding.id)}
          <div class='security-audit-finding security-audit-finding--{finding.status}'>
            <div class='security-audit-finding-head'>
              <span class='sa-badge sa-badge--{finding.status}'>{finding.status.toUpperCase()}</span>
              <span class='sa-badge sa-badge--sev-{finding.severity}'>{finding.severity.toUpperCase()}</span>
              <strong class='security-audit-finding-title'>{finding.title}</strong>
              <span class='security-audit-finding-cat'>{finding.category}</span>
            </div>
            <p class='security-audit-finding-summary'>{finding.summary}</p>
            {#if finding.status !== 'pass' && finding.remediation}
              <p class='security-audit-finding-fix'>
                <strong>{i18next.t('security-audit-remediation')}:</strong> {finding.remediation}
              </p>
            {/if}
          </div>
        {/each}
      </div>
    </section>

    <section class='security-audit-section'>
      <div class='security-audit-section-header'>
        <h3>{i18next.t('security-audit-deps-heading')}</h3>
        {#if report.online_cve_checked}
          <div class='security-audit-filters'>
            <button
              type='button'
              class='btn btn-sm'
              class:btn-primary={depScopeFilter === 'runtime'}
              class:btn-secondary={depScopeFilter !== 'runtime'}
              onclick={() => { depScopeFilter = 'runtime'; }}
            >
              Runtime ({report.summary.dependencies.runtime_total})
            </button>
            <button
              type='button'
              class='btn btn-sm'
              class:btn-primary={depScopeFilter === 'all'}
              class:btn-secondary={depScopeFilter !== 'all'}
              onclick={() => { depScopeFilter = 'all'; }}
            >
              {i18next.t('security-audit-filter-all')} ({report.summary.dependencies.total_advisories})
            </button>
          </div>
        {/if}
      </div>

      <p class='security-audit-lockfiles'>
        composer.lock: {report.dependencies.lockfiles.composer_lock.present
          ? `${report.dependencies.lockfiles.composer_lock.runtime_packages} runtime, ${report.dependencies.lockfiles.composer_lock.dev_packages ?? 0} dev`
          : 'missing'}
        &nbsp;|&nbsp;
        yarn.lock: {report.dependencies.lockfiles.yarn_lock.present
          ? `${report.dependencies.lockfiles.yarn_lock.runtime_packages} runtime, ${report.dependencies.lockfiles.yarn_lock.build_packages ?? 0} build`
          : 'missing'}
      </p>

      {#each report.dependencies.errors as err, idx (idx)}
        <div class='alert alert-warning'>{err}</div>
      {/each}

      {#if !report.online_cve_checked}
        <p class='smallgray'>{i18next.t('security-audit-online-hint')}</p>
      {:else if visibleAdvisories.length === 0}
        <div class='alert alert-success'>{i18next.t('security-audit-no-cves')}</div>
      {:else}
        <div class='table-responsive'>
          <table class='table table-sm security-audit-table'>
            <thead>
              <tr>
                <th>Severity</th>
                <th>Scope</th>
                <th>Ecosystem</th>
                <th>Package</th>
                <th>Advisory</th>
                <th>Summary</th>
              </tr>
            </thead>
            <tbody>
              {#each visibleAdvisories as adv, idx (`${adv.ecosystem}-${adv.package}-${adv.id}-${idx}`)}
                <tr>
                  <td><span class='sa-badge sa-badge--sev-{adv.severity}'>{adv.severity.toUpperCase()}</span></td>
                  <td><span class='sa-badge sa-badge--scope-{adv.scope}'>{adv.scope}</span></td>
                  <td>{adv.ecosystem}</td>
                  <td><code>{adv.package}@{adv.installed_version}</code></td>
                  <td>
                    {#if adv.url}
                      <a href={adv.url} target='_blank' rel='noopener noreferrer'>{adv.id}</a>
                    {:else}
                      {adv.id}
                    {/if}
                  </td>
                  <td>{adv.title}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
    </section>
  {/if}
</div>
