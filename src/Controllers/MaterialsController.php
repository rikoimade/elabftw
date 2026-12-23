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

use Override;

use function _;

/**
 * Controller for materials.php (Materials Science Workbench).
 */
final class MaterialsController extends AbstractHtmlController
{
    #[Override]
    protected function getTemplate(): string
    {
        return 'materials.html';
    }

    #[Override]
    protected function getPageTitle(): string
    {
        return _('Materials tools');
    }
}
