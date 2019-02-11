<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Providers;

use Illuminate\Support\ServiceProvider;
use CBS\IntegrationHub\IntegrationHubBuffer\Services\CanStartChecker;
use CBS\IntegrationHub\IntegrationHubBuffer\Console\Command\EventSelector;
use professionalweb\IntegrationHub\IntegrationHub\Providers\IntegrationHubProvider;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker as ICanStartChecker;

class IntegrationHubBufferProvider extends ServiceProvider
{
    public function boot(): void
    {
        $this->commands([EventSelector::class]);

        $this->loadRoutesFrom(__DIR__ . '/../routes/api.php');
    }

    public function register(): void
    {
        $this->app->bind(ICanStartChecker::class, CanStartChecker::class);
        $this->app->register(IntegrationHubProvider::class);
    }
}