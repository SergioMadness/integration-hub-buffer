<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Interfaces;

/**
 * Interface for service to check can we start to
 * @package CBS\IntegrationHub\IntegrationHubBuffer\Interfaces
 */
interface CanStartChecker
{
    /**
     * Check it
     *
     * @return bool
     */
    public function check(): bool;
}