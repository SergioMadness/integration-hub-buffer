<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Console\Command;

use Illuminate\Console\Command;
use Illuminate\Foundation\Bus\DispatchesJobs;
use professionalweb\IntegrationHub\Bitrix24\Interfaces\Bitrix24Service;
use professionalweb\IntegrationHub\IntegrationHubCommon\Jobs\NewRequest;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\EventData;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Repositories\RequestRepository;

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

    public function handle(RequestRepository $repository, Bitrix24Service $bitrix24Service): void
    {
        $bitrix24Service->setSettings(config('buffer.bitrix', []));

        $offset = 0;
        $offsetNum = 100;
        $userIdsToCheck = config('buffer.managers', []);
        $interval = config('buffer.interval', '');
        if ($this->checkInterval($interval) && !empty($bitrix24Service->filterOnline($userIdsToCheck))) {
            do {
                $collection = $repository->get(['status' => EventData::STATUS_RETRY], ['id' => 'asc'], $offsetNum, $offset);
                $collection->each(function (EventData $model) {
                    $this->dispatch(
                        (new NewRequest($model))
                            ->onConnection(config('integration-hub.new-event-connection'))
                            ->onQueue(config('integration-hub.new-event-queue'))
                    );
                });
                $offset += $offsetNum;
            } while ($collection->isNotEmpty());
        }
    }

    /**
     * Check interval
     *
     * @param string $interval
     *
     * @return bool
     */
    protected function checkInterval(string $interval): bool
    {
        if (empty($interval)) {
            return true;
        }
        $parts = explode('-', $interval);
        $currentTime = time();

        return strtotime(date('Y-m-d ' . $parts[0])) < $currentTime && (!isset($parts[1]) || strtotime(date('Y-m-d ' . $parts[1])) > $currentTime);
    }
}