<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces;

/**
 * Interface for service to check can we start to
 */
interface CanStartChecker
{
    /**
     * Check it
     */
    public function check(array $data = []): bool;
}