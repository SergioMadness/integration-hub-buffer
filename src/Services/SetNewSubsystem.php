<?php

declare(strict_types=1);

namespace CBS\IntegrationHub\IntegrationHubBuffer\Services;

use professionalweb\IntegrationHub\IntegrationHubDB\Models\Request;
use CBS\IntegrationHub\IntegrationHubBuffer\Models\BufferSetNewOptions;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\EventData;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Services\Subsystem;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\ProcessOptions;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\SetNewSubsystem as ISetNewSubsystem;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\SubsystemOptions;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Repositories\RequestRepository;

class SetNewSubsystem implements ISetNewSubsystem
{

    /**
     * @var ProcessOptions
     */
    private $processOptions;

    /**
     * @var RequestRepository
     */
    private $requestRepository;

    public function __construct(RequestRepository $requestRepository)
    {
        $this->setRequestRepository($requestRepository);
    }

    /**
     * Set options with values
     */
    public function setProcessOptions(ProcessOptions $options): Subsystem
    {
        $this->processOptions = $options;

        return $this;
    }

    /**
     * Get available options
     */
    public function getAvailableOptions(): SubsystemOptions
    {
        return new BufferSetNewOptions();
    }

    /**
     * Process event data
     */
    public function process(EventData $eventData): EventData
    {
        /** @var Request $model */
        $model = $this->getRequestRepository()->model($eventData->getId());
        if ($model !== null) {
            $model->setStatus(EventData::STATUS_NEW);
            $model->setCurrentStep($model->getCurrentFlow(), 'start');
            $this->getRequestRepository()->save($model);
        }
        exit;
    }

    public function getRequestRepository(): RequestRepository
    {
        return $this->requestRepository;
    }

    /**
     * @return SetNewSubsystem
     */
    public function setRequestRepository(RequestRepository $requestRepository): self
    {
        $this->requestRepository = $requestRepository;

        return $this;
    }
}