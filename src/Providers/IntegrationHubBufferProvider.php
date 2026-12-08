<?php

declare(strict_types=1);

namespace professionalweb\IntegrationHub\IntegrationHubBuffer\Providers;

use Illuminate\Support\ServiceProvider;
use Illuminate\Console\Scheduling\Schedule;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Console\Commands\SendAll;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Services\CanStartChecker;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Services\SetNewSubsystem;
use professionalweb\IntegrationHub\IntegrationHub\Providers\IntegrationHubProvider;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Console\Commands\EventSelector;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Http\Controllers\EventController;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker as ICanStartChecker;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Interfaces\SetNewSubsystem as ISetNewSubsystem;

class IntegrationHubBufferProvider extends ServiceProvider
{
    public function boot(): void
    {
        $this->commands([EventSelector::class, SendAll::class]);

        if (!config('buffer.capacity_checks', true) && !filled(config('buffer.interval'))) {
            return;
        }
        $this->app->booted(static function (): void {
            /** @var Schedule $scheduler */
            $scheduler = app(Schedule::class);
            $scheduler->command('buffer:start')->everyTenMinutes()->withoutOverlapping();
        });
    }

    public function register(): void
    {
        config(['integration-hub.intake-controller' => EventController::class]);
        $this->app->register(EventServiceProvider::class);
        $this->app->register(IntegrationHubProvider::class);
        $this->app->bind(ICanStartChecker::class, CanStartChecker::class);
        $this->app->bind(ISetNewSubsystem::class, SetNewSubsystem::class);
    }
}
