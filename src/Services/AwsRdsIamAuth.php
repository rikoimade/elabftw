<?php

/**
 * @author Riko / Custom eLabFTW Fork
 * @copyright 2026
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Services;

use Aws\Credentials\CredentialProvider;
use Aws\Credentials\CredentialsInterface;
use Aws\Signature\SignatureV4;
use Elabftw\Exceptions\ImproperActionException;
use GuzzleHttp\Psr7\Request;
use GuzzleHttp\Psr7\Uri;

use function http_build_query;
use function sprintf;
use function str_replace;
use function trim;

use const PHP_QUERY_RFC3986;

/**
 * Generate short-lived AWS RDS IAM database authentication tokens using SigV4.
 *
 * Allows connecting to AWS RDS / Aurora MySQL via IAM Roles (EC2 IMDSv2, ECS Task Role,
 * EKS IRSA) with zero static DB passwords in docker-compose.yml or environment variables.
 */
final class AwsRdsIamAuth
{
    public const int DEFAULT_LIFETIME_MINUTES = 15;

    public const int MAX_LIFETIME_MINUTES = 15;

    /**
     * Generate a temporary RDS IAM authentication token for MySQL/Aurora.
     */
    public static function generateToken(
        string $host,
        int $port,
        string $username,
        string $region,
        ?CredentialsInterface $credentials = null,
        int $lifetimeMinutes = self::DEFAULT_LIFETIME_MINUTES,
        ?int $startTime = null,
    ): string {
        $host = trim($host);
        $username = trim($username);
        $region = trim($region);

        if ($host === '' || $port <= 0 || $username === '' || $region === '') {
            throw new ImproperActionException(
                'RDS IAM authentication requires non-empty DB_HOST, DB_PORT, DB_USER, and DB_IAM_REGION (or AWS_REGION).',
            );
        }

        if ($lifetimeMinutes < 1 || $lifetimeMinutes > self::MAX_LIFETIME_MINUTES) {
            throw new ImproperActionException(
                sprintf('RDS IAM auth token lifetime must be between 1 and %d minutes.', self::MAX_LIFETIME_MINUTES),
            );
        }

        $resolvedCredentials = $credentials ?? self::resolveDefaultCredentials();

        $uri = (new Uri())
            ->withScheme('https')
            ->withHost($host)
            ->withPort($port)
            ->withPath('/')
            ->withQuery(http_build_query(
                array(
                    'Action' => 'connect',
                    'DBUser' => $username,
                ),
                '',
                '&',
                PHP_QUERY_RFC3986,
            ));

        $request = new Request('GET', $uri);
        $signer = new SignatureV4('rds-db', $region);
        $options = $startTime !== null ? array('start_time' => $startTime) : array();
        $signedRequest = $signer->presign(
            $request,
            $resolvedCredentials,
            sprintf('+%d minutes', $lifetimeMinutes),
            $options,
        );

        // AWS RDS expects the presigned URL without the leading https:// scheme.
        return str_replace('https://', '', (string) $signedRequest->getUri());
    }

    private static function resolveDefaultCredentials(): CredentialsInterface
    {
        $provider = CredentialProvider::defaultProvider();
        $resolved = $provider()->wait();
        if (!$resolved instanceof CredentialsInterface) {
            throw new ImproperActionException('Failed to resolve AWS credentials for RDS IAM authentication.');
        }
        return $resolved;
    }
}
