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

use Elabftw\Models\Folders;
use Override;

use function _;
use function array_merge;

/**
 * Controller for graph.php (Relation Graph View).
 */
final class GraphController extends AbstractHtmlController
{
    #[Override]
    protected function getTemplate(): string
    {
        return 'graph.html';
    }

    #[Override]
    protected function getPageTitle(): string
    {
        return _('Relation graph');
    }

    #[Override]
    protected function getData(): array
    {
        $folders = $this->app->Users->getTeam() > 0
            ? new Folders($this->app->Users)->readAllForTeam()
            : array();

        return array_merge(
            parent::getData(),
            array(
                'foldersArr' => $folders,
            ),
        );
    }
}
