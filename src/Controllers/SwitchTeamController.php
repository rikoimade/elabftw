<?php

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Controllers;

use Closure;
use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\UnauthorizedException;
use Elabftw\Interfaces\ControllerInterface;
use Elabftw\Models\Users\AuthenticatedUser;
use Elabftw\Models\Users\Users;
use Elabftw\Params\Guard;
use Elabftw\Services\TeamsHelper;
use JsonException;
use Override;
use Symfony\Component\HttpFoundation\Cookie;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpFoundation\Session\SessionInterface;

use function _;
use function http_build_query;
use function in_array;
use function is_array;
use function is_scalar;
use function is_string;
use function json_decode;
use function ltrim;
use function parse_str;
use function parse_url;
use function str_contains;
use function str_starts_with;
use function strtolower;
use function time;

/**
 * Instant session-based team switching from the workspace sidebar.
 */
final class SwitchTeamController implements ControllerInterface
{
    private const array ALLOWED_REDIRECT_PAGES = array(
        'dashboard.php',
        'experiments.php',
        'database.php',
        'templates.php',
        'resources-templates.php',
        'experiments-categories.php',
        'experiments-status.php',
        'resources-categories.php',
        'resources-status.php',
        'scheduler.php',
        'team.php',
        'compounds.php',
        'inventory.php',
        'syc.php',
        'profile.php',
        'ucp.php',
        'admin.php',
        'sysconfig.php',
        'graph.php',
        'help.php',
        'materials.php',
    );

    private const array SAFE_QUERY_PARAMS = array(
        'scope',
        'tab',
        'bookable',
    );

    /** @var Closure(int, int): bool */
    private readonly Closure $membershipChecker;

    /**
     * @param null|Closure(int, int): bool $membershipChecker
     */
    public function __construct(
        private readonly Request $Request,
        private readonly SessionInterface $Session,
        private readonly Users $Users,
        private readonly int $cookieValidityTime,
        ?Closure $membershipChecker = null,
    ) {
        $this->membershipChecker = $membershipChecker
            ?? static fn(int $teamId, int $userid): bool => new TeamsHelper($teamId)->isActiveUserInTeam($userid);
    }

    #[Override]
    public function getResponse(): Response
    {
        if (
            $this->Request->getMethod() !== Request::METHOD_POST
            || $this->Request->getRealMethod() !== Request::METHOD_POST
        ) {
            throw new ImproperActionException('Invalid request method.');
        }

        if (!$this->Users instanceof AuthenticatedUser) {
            throw new UnauthorizedException();
        }

        if ($this->Users->impersonatorId !== null) {
            throw new ForbiddenException(_('Impersonation is read-only: this action is not possible while impersonating a user.'));
        }

        $params = $this->readRequestParams();
        $targetTeamId = Guard::getNonZeroPositiveIntValueOfRequiredParam('team_id', $params);

        if (!($this->membershipChecker)($targetTeamId, $this->Users->getUserid())) {
            throw new ForbiddenException(_('You do not have access to this team.'));
        }

        $this->Session->set('team', $targetTeamId);

        $redirect = is_string($params['redirect'] ?? null) ? $params['redirect'] : null;
        $Response = new JsonResponse(array(
            'team_id' => $targetTeamId,
            'redirect_url' => self::resolveRedirectUrl($redirect),
        ));

        // Keep remember-me team selection aligned with the newly active team.
        if ($this->Request->cookies->has('token')) {
            $Response->headers->setCookie(
                Cookie::create(
                    name: 'token_team',
                    value: (string) $targetTeamId,
                    expire: time() + 60 * $this->cookieValidityTime,
                    path: '/',
                    domain: '',
                    secure: true,
                    httpOnly: true,
                    raw: false,
                    sameSite: Cookie::SAMESITE_LAX,
                ),
            );
        }

        return $Response;
    }

    /**
     * Keep navigation on a safe internal page while dropping team-specific IDs/filters.
     */
    public static function resolveRedirectUrl(?string $redirect): string
    {
        if ($redirect === null || $redirect === '' || str_starts_with($redirect, '//') || str_contains($redirect, '\\')) {
            return '/dashboard.php';
        }

        $parsed = parse_url($redirect);
        if (
            !is_array($parsed)
            || isset($parsed['scheme'])
            || isset($parsed['host'])
            || isset($parsed['user'])
            || isset($parsed['pass'])
            || isset($parsed['port'])
        ) {
            return '/dashboard.php';
        }

        $page = ltrim($parsed['path'] ?? '', '/');
        if (!in_array($page, self::ALLOWED_REDIRECT_PAGES, true)) {
            return '/dashboard.php';
        }

        $safeQuery = array();
        if (isset($parsed['query']) && $parsed['query'] !== '') {
            parse_str($parsed['query'], $rawQuery);
            foreach (self::SAFE_QUERY_PARAMS as $param) {
                if (isset($rawQuery[$param]) && is_scalar($rawQuery[$param]) && (string) $rawQuery[$param] !== '') {
                    $safeQuery[$param] = (string) $rawQuery[$param];
                }
            }
        }

        return '/' . $page . ($safeQuery !== array() ? '?' . http_build_query($safeQuery) : '');
    }

    private function readRequestParams(): array
    {
        $contentType = strtolower((string) $this->Request->headers->get('Content-Type', ''));
        if (str_starts_with($contentType, 'application/json')) {
            $raw = $this->Request->getContent();
            if ($raw === '') {
                return array();
            }
            try {
                $decoded = json_decode($raw, true, 16, JSON_THROW_ON_ERROR);
            } catch (JsonException) {
                throw new ImproperActionException('Invalid JSON payload.');
            }
            if (!is_array($decoded)) {
                throw new ImproperActionException('Invalid JSON payload.');
            }
            return $decoded;
        }

        return $this->Request->request->all();
    }
}
