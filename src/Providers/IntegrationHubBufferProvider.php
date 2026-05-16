<?php

declare(strict_types=1);

namespace CBS\IntegrationHub\IntegrationHubBuffer\Providers;

use Illuminate\Support\ServiceProvider;
use Illuminate\Console\Scheduling\Schedule;
use CBS\IntegrationHub\IntegrationHubBuffer\Console\Command\SendAll;
use CBS\IntegrationHub\IntegrationHubBuffer\Services\CanStartChecker;
use CBS\IntegrationHub\IntegrationHubBuffer\Services\SetNewSubsystem;
use CBS\IntegrationHub\IntegrationHubBuffer\Console\Command\EventSelector;
use professionalweb\IntegrationHub\IntegrationHub\Providers\IntegrationHubProvider;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker as ICanStartChecker;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\SetNewSubsystem as ISetNewSubsystem;

class IntegrationHubBufferProvider extends ServiceProvider
{
    public function boot(): void
    {
        $this->commands([EventSelector::class, SendAll::class]);

        $this->loadRoutesFrom(__DIR__ . '/../routes/api.php');

        $this->app->booted(static function (): void {
            /** @var Schedule $scheduler */
            $scheduler = app(Schedule::class);
            $scheduler->command('buffer:start')->everyTenMinutes()->withoutOverlapping();
        });
    }

    public function register(): void
    {
        $this->app->register(EventServiceProvider::class);
        $this->app->register(IntegrationHubProvider::class);
        $this->app->bind(ICanStartChecker::class, CanStartChecker::class);
        $this->app->bind(ISetNewSubsystem::class, SetNewSubsystem::class);
    }
}