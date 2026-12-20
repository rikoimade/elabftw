<?php

declare(strict_types=1);

/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Controllers;

use Elabftw\Exceptions\ForbiddenException;
use Elabftw\Exceptions\ImproperActionException;
use Elabftw\Exceptions\MissingRequiredKeyException;
use Elabftw\Exceptions\UnauthorizedException;
use Elabftw\Models\Users\AnonymousUser;
use Elabftw\Traits\TestsUtilsTrait;
use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpFoundation\Session\Session;
use Symfony\Component\HttpFoundation\Session\Storage\MockArraySessionStorage;

use function json_decode;
use function json_encode;

final class SwitchTeamControllerTest extends \PHPUnit\Framework\TestCase
{
    use TestsUtilsTrait;

    private Session $session;

    protected function setUp(): void
    {
        $this->session = new Session(new MockArraySessionStorage());
        $this->session->set('team', 1);
    }

    public function testSwitchTeamUpdatesSessionAndReturnsRedirect(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            server: array('CONTENT_TYPE' => 'application/json'),
            content: json_encode(array('team_id' => 2, 'redirect' => '/experiments.php?mode=view&id=99&scope=2'), JSON_THROW_ON_ERROR),
        );

        $controller = new SwitchTeamController(
            $request,
            $this->session,
            $user,
            300,
            static fn(int $teamId, int $userid): bool => $teamId === 2 && $userid === $user->getUserid(),
        );

        $response = $controller->getResponse();
        $data = json_decode((string) $response->getContent(), true, 16, JSON_THROW_ON_ERROR);

        $this->assertSame(Response::HTTP_OK, $response->getStatusCode());
        $this->assertSame(2, $this->session->get('team'));
        $this->assertSame(2, $data['team_id']);
        $this->assertSame('/experiments.php?scope=2', $data['redirect_url']);
        $this->assertCount(0, $response->headers->getCookies());
    }

    public function testSwitchTeamRefreshesTokenTeamCookieWhenRememberMeTokenPresent(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            parameters: array('team_id' => 3, 'redirect' => '/database.php'),
            cookies: array('token' => 'existing-remember-me-token'),
        );

        $controller = new SwitchTeamController(
            $request,
            $this->session,
            $user,
            300,
            static fn(int $teamId, int $userid): bool => $teamId === 3 && $userid === $user->getUserid(),
        );

        $response = $controller->getResponse();
        $cookies = $response->headers->getCookies();

        $this->assertCount(1, $cookies);
        $this->assertSame('token_team', $cookies[0]->getName());
        $this->assertSame('3', $cookies[0]->getValue());
        $this->assertTrue($cookies[0]->isHttpOnly());
        $this->assertTrue($cookies[0]->isSecure());
    }

    public function testSwitchTeamRejectsGetRequest(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create('/app/controllers/SwitchTeamController.php', Request::METHOD_GET);

        $controller = new SwitchTeamController($request, $this->session, $user, 300);

        $this->expectException(ImproperActionException::class);
        $controller->getResponse();
    }

    public function testSwitchTeamRejectsAnonymousUser(): void
    {
        $anon = new AnonymousUser(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            parameters: array('team_id' => 2),
        );

        $controller = new SwitchTeamController($request, $this->session, $anon, 300);

        $this->expectException(UnauthorizedException::class);
        $controller->getResponse();
    }

    public function testSwitchTeamRejectsImpersonatedSession(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $user->impersonatorId = 999;

        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            parameters: array('team_id' => 2),
        );

        $controller = new SwitchTeamController(
            $request,
            $this->session,
            $user,
            300,
            static fn(int $teamId, int $userid): bool => true,
        );

        $this->expectException(ForbiddenException::class);
        $controller->getResponse();
    }

    public function testSwitchTeamRejectsUnauthorizedTeam(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            parameters: array('team_id' => 999),
        );

        $controller = new SwitchTeamController(
            $request,
            $this->session,
            $user,
            300,
            static fn(int $teamId, int $userid): bool => false,
        );

        $this->expectException(ForbiddenException::class);
        $controller->getResponse();
    }

    public function testSwitchTeamRejectsMissingTeamId(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            server: array('CONTENT_TYPE' => 'application/json'),
            content: '{}',
        );

        $controller = new SwitchTeamController($request, $this->session, $user, 300);

        $this->expectException(MissingRequiredKeyException::class);
        $controller->getResponse();
    }

    public function testSwitchTeamRejectsInvalidJson(): void
    {
        $user = $this->getRegularUserInTeam(1);
        $request = Request::create(
            '/app/controllers/SwitchTeamController.php',
            Request::METHOD_POST,
            server: array('CONTENT_TYPE' => 'application/json'),
            content: '{not-valid-json',
        );

        $controller = new SwitchTeamController($request, $this->session, $user, 300);

        $this->expectException(ImproperActionException::class);
        $controller->getResponse();
    }

    #[TestWith(array(null, '/dashboard.php'))]
    #[TestWith(array('', '/dashboard.php'))]
    #[TestWith(array('/experiments.php', '/experiments.php'))]
    #[TestWith(array('/experiments.php?mode=view&id=42&scope=1', '/experiments.php?scope=1'))]
    #[TestWith(array('/database.php?bookable=1&category=12', '/database.php?bookable=1'))]
    #[TestWith(array('/team.php?tab=2', '/team.php?tab=2'))]
    #[TestWith(array('https://evil.example/experiments.php', '/dashboard.php'))]
    #[TestWith(array('//evil.example/experiments.php', '/dashboard.php'))]
    #[TestWith(array('/\\evil.example', '/dashboard.php'))]
    #[TestWith(array('/unknown-page.php', '/dashboard.php'))]
    public function testResolveRedirectUrl(?string $input, string $expected): void
    {
        $this->assertSame($expected, SwitchTeamController::resolveRedirectUrl($input));
    }
}
