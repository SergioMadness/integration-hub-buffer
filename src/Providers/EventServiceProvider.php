<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Providers;

use professionalweb\IntegrationHub\IntegrationHubBuffer\Listeners\SetNewListener;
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
