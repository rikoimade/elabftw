<?php

/**
 * @author Nicolas CARPi <nico-git@deltablot.email>
 * @copyright 2025 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Elabftw;

use Elabftw\Exceptions\ImproperActionException;
use Symfony\Component\Validator\Constraints\Url;
use Symfony\Component\Validator\Validation;

use function count;
use function file_get_contents;
use function filemtime;
use function getenv;
use function is_file;
use function is_readable;
use function is_string;
use function sprintf;
use function str_ends_with;
use function strtolower;
use function trim;

/**
 * For dealing with Environment values passed to php-fpm.
 *
 * Supports Docker/Kubernetes secret files via `<KEY>_FILE` (e.g., `DB_PASSWORD_FILE=/run/secrets/db_password`,
 * `SECRET_KEY_FILE`, `ELAB_AWS_ACCESS_KEY_FILE`, `ELAB_AWS_SECRET_KEY_FILE`) so plaintext credentials
 * never need to be stored in docker-compose.yml or container environment variables.
 */
final class Env
{
    /** @var array<string, array{mtime: int, value: string}> */
    private static array $secretFileCache = array();

    public static function asString(string $key): string
    {
        $val = self::get($key);
        if (is_string($val) && trim($val) !== '') {
            return trim($val);
        }

        if (!str_ends_with($key, '_FILE')) {
            $filePath = self::get($key . '_FILE');
            if (is_string($filePath) && trim($filePath) !== '') {
                return self::readSecretFile($key, trim($filePath));
            }
        }

        return '';
    }

    public static function hasSecretFile(string $key): bool
    {
        if (str_ends_with($key, '_FILE')) {
            return false;
        }
        $filePath = self::get($key . '_FILE');
        return is_string($filePath) && trim($filePath) !== '';
    }

    public static function hasPlaintextEnv(string $key): bool
    {
        $val = self::get($key);
        return is_string($val) && trim($val) !== '';
    }

    public static function asInt(string $key): int
    {
        return (int) self::get($key);
    }

    public static function asBool(string $key): bool
    {
        $val = self::get($key);
        if ($val === false) {
            // not set will be bool false
            return false;
        }
        return strtolower($val) === 'true';
    }

    public static function asUrl(string $key): string
    {
        $val = self::asString($key);
        $validator = Validation::createValidator();
        $violations = $validator->validate($val, new Url(requireTld: false));
        if (count($violations) > 0) {
            throw new ImproperActionException(sprintf('Error fetching %s: malformed URL.', $key));
        }
        return $val;
    }

    private static function readSecretFile(string $key, string $filePath): string
    {
        if (!is_file($filePath) || !is_readable($filePath)) {
            throw new ImproperActionException(sprintf('Secret file specified by %s_FILE is not readable.', $key));
        }
        $mtime = @filemtime($filePath);
        $mtimeInt = $mtime === false ? -1 : $mtime;
        if (
            isset(self::$secretFileCache[$filePath])
            && self::$secretFileCache[$filePath]['mtime'] === $mtimeInt
        ) {
            return self::$secretFileCache[$filePath]['value'];
        }
        $content = @file_get_contents($filePath);
        if (!is_string($content)) {
            throw new ImproperActionException(sprintf('Failed to read secret file specified by %s_FILE.', $key));
        }
        $trimmed = trim($content);
        self::$secretFileCache[$filePath] = array(
            'mtime' => $mtimeInt,
            'value' => $trimmed,
        );
        return $trimmed;
    }

    private static function get(string $key): mixed
    {
        return getenv($key);
    }
}
