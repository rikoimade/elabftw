<?php

declare(strict_types=1);

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Elabftw;

use Elabftw\Controllers\SwitchTeamController;
use Elabftw\Enums\Messages;
use Elabftw\Exceptions\AppException;
use Exception;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpFoundation\Response;

use function dirname;

/**
 * Switch the active team for the current session without logging out.
 * CSRF validation and impersonation guards run in init.inc.php.
 */
require_once dirname(__DIR__) . '/init.inc.php';

$isAjax = $App->Request->headers->get('X-Requested-With') === 'XMLHttpRequest';
$Response = new Response();

try {
    $Response = new SwitchTeamController(
        $App->Request,
        $App->Session,
        $App->Users,
        (int) $App->Config->configArr['cookie_validity_time'],
    )->getResponse();
} catch (AppException $e) {
    if ($isAjax) {
        $userid = $App->Session->get('userid') ?? -1;
        $e->emitLog($App->Log, $userid);
        $message = $e->getHttpCode() >= Response::HTTP_INTERNAL_SERVER_ERROR
            ? Messages::CriticalError->toHuman()
            : $e->getMessage();
        $Response = new JsonResponse(
            array(
                'code' => $e->getHttpCode(),
                'message' => $message,
            ),
            $e->getHttpCode(),
        );
    } else {
        $Response = $App->getResponseFromException($e);
    }
} catch (Exception $e) {
    if ($isAjax) {
        $App->Log->error('', array(
            array('userid' => $App->Session->get('userid') ?? -1),
            array('Exception' => $e),
        ));
        $Response = new JsonResponse(
            array(
                'code' => Response::HTTP_INTERNAL_SERVER_ERROR,
                'message' => Messages::CriticalError->toHuman(),
            ),
            Response::HTTP_INTERNAL_SERVER_ERROR,
        );
    } else {
        $Response = $App->getResponseFromException($e);
    }
} finally {
    $Response->send();
}
