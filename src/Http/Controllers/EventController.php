<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Http\Controllers;

use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker;
use professionalweb\IntegrationHub\IntegrationHubDB\Models\Request as RequestModel;
use professionalweb\IntegrationHub\IntegrationHubDB\Repositories\RequestRepository;
use professionalweb\IntegrationHub\IntegrationHub\Http\Controllers\EventController as BaseEventController;

class EventController extends BaseEventController
{
    /**
     * @var CanStartChecker
     */
    private $startChecker;

    public function __construct(RequestRepository $repository, CanStartChecker $startChecker)
    {
        $this->setStartChecker($startChecker);

        parent::__construct($repository);
    }

    /**
     * Send request
     *
     * @param RequestModel $model
     */
    protected function sendEvent(RequestModel $model): void
    {
        if ($this->getStartChecker()->check($model->toArray())) {
            parent::sendEvent($model);
        }
    }

    /**
     * @return CanStartChecker
     */
    public function getStartChecker(): CanStartChecker
    {
        return $this->startChecker;
    }

    /**
     * @param CanStartChecker $startChecker
     *
     * @return EventController
     */
    public function setStartChecker(CanStartChecker $startChecker): self
    {
        $this->startChecker = $startChecker;

        return $this;
    }
}