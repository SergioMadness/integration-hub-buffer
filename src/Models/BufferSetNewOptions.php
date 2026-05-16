<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Models;

use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\SubsystemOptions;

/**
 * Subsystem options
 */
class BufferSetNewOptions implements SubsystemOptions
{

    /**
     * Get available fields for mapping
     */
    public function getAvailableFields(): array
    {
        return [];
    }

    /**
     * Get array fields, that subsystem generates
     */
    public function getAvailableOutFields(): array
    {
        return [];
    }

    /**
     * Get service settings
     */
    public function getOptions(): array
    {
        return [];
    }
}