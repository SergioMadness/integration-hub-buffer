<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces;

use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Services\Subsystem;

interface SetNewSubsystem extends Subsystem
{
    public const BUFFER_SET_NEW = 'buffer-set-new';
}