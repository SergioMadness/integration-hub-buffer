<?php namespace professionalweb\IntegrationHub\Bitrix24\Listeners;

use CBS\IntegrationHub\IntegrationHubBuffer\Services\SetNewSubsystem;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Events\EventToProcess;

class SetNewListener
{
    public function handle(EventToProcess $eventToProcess)
    {
        if ($eventToProcess->getProcessOptions()->getSubsystemId() === SetNewSubsystem::class) {
            app(SetNewSubsystem::class)->setProcessOptions($eventToProcess->getProcessOptions())->process($eventToProcess->getEventData());
        }
    }
}