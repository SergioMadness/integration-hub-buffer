<?php

declare(strict_types=1);

namespace CBS\IntegrationHub\IntegrationHubBuffer\Models;

use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\SubsystemOptions;

/**
 * Subsystem options
 * @package professionalweb\IntegrationHub\Bitrix24\Models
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