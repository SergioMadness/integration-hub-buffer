<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Console\Commands;

use Log;
use Illuminate\Console\Command;
use Illuminate\Foundation\Bus\DispatchesJobs;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker;
use professionalweb\IntegrationHub\Bitrix24\Interfaces\Bitrix24Service;
use professionalweb\IntegrationHub\IntegrationHubCommon\Jobs\NewRequest;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\EventData;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Repositories\RequestRepository;
use function count;

class EventSelector extends Command
{
    use DispatchesJobs;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'buffer:start';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Start buffer work';

    public function handle(RequestRepository $repository, CanStartChecker $startChecker, Bitrix24Service $bitrix24Service): void
    {
//        $offset = 0;
//        $offsetNum = 100;
        Log::info($this->getName());
        $userIdsToCheck = config('buffer.managers', []);
        $bitrix24Service->setSettings(config('buffer.bitrix', []));
        $onlineQty = $bitrix24Service->filterOnline($userIdsToCheck);
        if (!empty($onlineQty) && $startChecker->check()) {
//            do {
            $collection = $repository->get(['status' => EventData::STATUS_NEW], ['id' => 'asc'], count($onlineQty));
            Log::info('New events: ' . $collection->count());
            $collection->each(function (EventData $model) {
                $this->dispatch(
                    (new NewRequest($model))
                        ->onConnection(config('integration-hub.new-event-connection'))
                        ->onQueue(config('integration-hub.new-event-queue'))
                );
            });
//                $offset += $offsetNum;
//            } while ($collection->isNotEmpty());
        } else {
            Log::info('');
        }
    }
}