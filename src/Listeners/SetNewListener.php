<?php

declare(strict_types=1);

namespace CBS\IntegrationHub\IntegrationHubBuffer\Listeners;

use CBS\IntegrationHub\IntegrationHubBuffer\Services\SetNewSubsystem;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Events\EventToProcess;

class SetNewListener
{
    public function handle(EventToProcess $eventToProcess)
    {
        if ($eventToProcess->getProcessOptions()->getSubsystemId() === SetNewSubsystem::BUFFER_SET_NEW) {
            app(SetNewSubsystem::class)->setProcessOptions($eventToProcess->getProcessOptions())->process($eventToProcess->getEventData());
        }
    }
}