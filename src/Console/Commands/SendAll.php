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

class SendAll extends Command
{
    use DispatchesJobs;

    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'buffer:all';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Start buffer work';

    public function handle(RequestRepository $repository, CanStartChecker $startChecker, Bitrix24Service $bitrix24Service): void
    {
        $offset = 0;
        $offsetNum = 100;
        Log::info($this->getName());

        do {
            $collection = $repository->get(['status' => EventData::STATUS_NEW, ['created_at', '>=', '2021-01-01']], ['created_at' => 'desc'], $offsetNum, $offset);
            $progressBar = $this->getOutput()->createProgressBar($collection->count());
            Log::info('New events: ' . $collection->count());
            $this->line('New events: ' . $collection->count());
            $collection->each(function (EventData $model) use ($progressBar) {
                $this->dispatch(
                    (new NewRequest($model))
                        ->onConnection('redis')
                        ->onQueue('buffer')
                );
                $progressBar->advance();
            });
            $progressBar->finish();
            $offset += $offsetNum;
        } while ($collection->isNotEmpty());
    }
}