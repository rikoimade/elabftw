<?php

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Models;

use Elabftw\Interfaces\QueryParamsInterface;
use Elabftw\Models\Users\Users;
use Elabftw\Services\SecurityAuditService;
use Override;

/**
 * Sysadmin-only REST endpoint for the built-in self vulnerability scanner.
 */
final class SecurityAudit extends AbstractRest
{
    public function __construct(
        private readonly Users $requester,
        private readonly ?SecurityAuditService $auditService = null,
    ) {
        parent::__construct();
    }

    #[Override]
    public function getApiPath(): string
    {
        return 'api/v2/security_audit/';
    }

    /**
     * Run a security posture + optional online dependency CVE scan.
     *
     * Query parameter `online=1` opts into querying Packagist & OSV.dev APIs.
     */
    #[Override]
    public function readAll(?QueryParamsInterface $queryParams = null): array
    {
        $this->requester->isSysadminOrExplode();
        $online = $queryParams !== null && $queryParams->getQuery()->getBoolean('online');
        $service = $this->auditService ?? new SecurityAuditService($this->Db);
        return $service->runAudit($online);
    }
}
