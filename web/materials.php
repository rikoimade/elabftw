<?php

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Elabftw;

use Elabftw\Controllers\MaterialsController;
use Exception;
use Symfony\Component\HttpFoundation\Response;

/**
 * Materials Science Workbench (calculators & characterization data plotter).
 */
require_once 'app/init.inc.php';

$Response = new Response();

try {
    $Response = new MaterialsController($App)->getResponse();
} catch (Exception $e) {
    $Response = $App->getResponseFromException($e);
} finally {
    $Response->send();
}
