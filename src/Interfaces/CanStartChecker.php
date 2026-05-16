<?php

declare(strict_types=1);

namespace CBS\IntegrationHub\IntegrationHubBuffer\Interfaces;

/**
 * Interface for service to check can we start to
 * @package CBS\IntegrationHub\IntegrationHubBuffer\Interfaces
 */
interface CanStartChecker
{
    /**
     * Check it
     */
    public function check(array $data = []): bool;
}