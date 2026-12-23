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

use Elabftw\Elabftw\BuildInfo;
use Override;

use function _;
use function array_merge;
use function explode;

/**
 * Controller for help.php (Custom Lab Guide & Help Center).
 */
final class HelpController extends AbstractHtmlController
{
    #[Override]
    protected function getTemplate(): string
    {
        return 'help.html';
    }

    #[Override]
    protected function getPageTitle(): string
    {
        return _('Help & Lab Guide');
    }

    #[Override]
    protected function getData(): array
    {
        $versionParts = explode('-', BuildInfo::VERSION, 2);

        return array_merge(
            parent::getData(),
            array(
                'customVersion' => BuildInfo::VERSION,
                'upstreamVersion' => $versionParts[0],
            ),
        );
    }
}
