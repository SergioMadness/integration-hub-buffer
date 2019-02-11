<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Services;

use professionalweb\IntegrationHub\IntegrationHubDB\Models\Request;
use CBS\IntegrationHub\IntegrationHubBuffer\Models\BufferSetNewOptions;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\EventData;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Services\Subsystem;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\ProcessOptions;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Models\SubsystemOptions;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\SetNewSubsystem as ISetNewSubsystem;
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
     *
     * @param ProcessOptions $options
     *
     * @return Subsystem
     */
    public function setProcessOptions(ProcessOptions $options): Subsystem
    {
        $this->processOptions = $options;

        return $this;
    }

    /**
     * Get available options
     *
     * @return SubsystemOptions
     */
    public function getAvailableOptions(): SubsystemOptions
    {
        return new BufferSetNewOptions();
    }

    /**
     * Process event data
     *
     * @param EventData $eventData
     *
     * @return EventData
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

    /**
     * @return RequestRepository
     */
    public function getRequestRepository(): RequestRepository
    {
        return $this->requestRepository;
    }

    /**
     * @param RequestRepository $requestRepository
     *
     * @return SetNewSubsystem
     */
    public function setRequestRepository(RequestRepository $requestRepository): self
    {
        $this->requestRepository = $requestRepository;

        return $this;
    }
}