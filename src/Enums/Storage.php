<?php

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2023 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Enums;

use Aws\Credentials\Credentials;
use Elabftw\Elabftw\Env;
use Elabftw\Interfaces\StorageInterface;
use Elabftw\Models\Config;
use Elabftw\Storage\Cache\ElabCache;
use Elabftw\Storage\Exports;
use Elabftw\Storage\Fixtures;
use Elabftw\Storage\Local;
use Elabftw\Storage\Memory;
use Elabftw\Storage\S3;

/**
 * This enum is responsible for providing a storage provider
 */
enum Storage: int
{
    case LOCAL = 1;
    case S3 = 2;
    case MEMORY = 3;
    case CACHE = 4;
    case FIXTURES = 5;
    case EXPORTS = 6;

    public function getStorage(): StorageInterface
    {
        $config = Config::getConfig();
        return match ($this) {
            $this::LOCAL => new Local(),
            $this::S3 => new S3(
                self::getS3Credentials(),
                $config->getS3Config(),
            ),
            $this::MEMORY => new Memory(),
            $this::CACHE => new ElabCache(),
            $this::FIXTURES => new Fixtures(),
            $this::EXPORTS => self::getExports($config),
        };
    }

    private static function getExports(Config $config): StorageInterface
    {
        if ($config->configArr['s3_exports_toggle'] === '1') {
            return new S3(
                self::getS3Credentials(),
                $config->getS3ExportsConfig(),
            );
        }
        return new Exports();
    }

    /**
     * Resolve S3 credentials from ELAB_AWS_* (including *_FILE Docker secrets).
     * Returns null when static keys are omitted so AWS SDK falls back to IAM roles
     * (EC2 IMDSv2 / ECS Task Role / EKS IRSA).
     */
    private static function getS3Credentials(): ?Credentials
    {
        $accessKey = Env::asString('ELAB_AWS_ACCESS_KEY');
        $secretKey = Env::asString('ELAB_AWS_SECRET_KEY');
        if ($accessKey === '' && $secretKey === '') {
            return null;
        }
        $sessionToken = Env::asString('ELAB_AWS_SESSION_TOKEN');
        if ($sessionToken === '') {
            $sessionToken = Env::asString('AWS_SESSION_TOKEN');
        }
        return new Credentials($accessKey, $secretKey, $sessionToken !== '' ? $sessionToken : null);
    }
}
