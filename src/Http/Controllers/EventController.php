<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Http\Controllers;

use Illuminate\Http\Request;
use Symfony\Component\HttpFoundation\Response;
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

    public function store(Request $request): Response
    {
        \Log::info('buffer event controller', $request->all());
        $conditions = config('buffer.filter', []);
        $data = $request->all();
        if (!isset($data['auth'])) {
            foreach ($conditions as $key => $value) {
                if (!isset($data[$key]) || (\is_array($value) && !in_array($data[$key], $value)) || (!\is_array($value) && $data[$key] != $value)) {
                    return response()->json($request->all());
                }
            }
        }

        return parent::store($request);
    }

    /**
     * Send request
     *
     * @param RequestModel $model
     */
    protected function sendEvent(RequestModel $model): void
    {
        if ($this->getStartChecker()->check()) {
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