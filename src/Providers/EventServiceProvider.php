<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Providers;

use professionalweb\IntegrationHub\Bitrix24\Listeners\SetNewListener;
use Illuminate\Foundation\Support\Providers\EventServiceProvider as ServiceProvider;
use professionalweb\IntegrationHub\IntegrationHubCommon\Interfaces\Events\EventToProcess;

class EventServiceProvider extends ServiceProvider
{
    /**
     * The event listener mappings for the application.
     *
     * @var array
     */
    protected $listen = [
        EventToProcess::class => [
            SetNewListener::class,
        ],
    ];
}
