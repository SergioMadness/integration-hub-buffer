<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Http\Controllers;

use Log;
use Illuminate\Http\Request;
use Symfony\Component\HttpFoundation\Response;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker;
use professionalweb\IntegrationHub\IntegrationHubDB\Models\Request as RequestModel;
use professionalweb\IntegrationHub\IntegrationHubDB\Repositories\RequestRepository;
use professionalweb\IntegrationHub\IntegrationHub\Http\Controllers\EventController as BaseEventController;
use function is_array;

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
        Log::info('buffer event controller', $request->all());
        $conditions = config('buffer.filter', []);
        $data = $request->all();
        if (!isset($data['auth'])) {
            foreach ($conditions as $key => $value) {
                if (!isset($data[$key]) || (is_array($value) && !in_array($data[$key], $value)) || (!is_array($value) && $data[$key] != $value)) {
                    return response()->json($request->all());
                }
            }
        }

        return parent::store($request);
    }

    /**
     * Send request
     */
    protected function sendEvent(RequestModel $model): void
    {
        Log::info('send event data', $model->getData()['original'] ?? []);
        if ($this->getStartChecker()->check($model->getData()['original'] ?? [])) {
            parent::sendEvent($model);
        }
    }

    public function getStartChecker(): CanStartChecker
    {
        return $this->startChecker;
    }

    /**
     * @return EventController
     */
    public function setStartChecker(CanStartChecker $startChecker): self
    {
        $this->startChecker = $startChecker;

        return $this;
    }
}