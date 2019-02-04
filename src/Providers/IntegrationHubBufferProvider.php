<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Providers;

use Illuminate\Support\ServiceProvider;
use CBS\IntegrationHub\IntegrationHubBuffer\Console\Command\EventSelector;

class IntegrationHubBufferProvider extends ServiceProvider
{
    public function boot(): void
    {
        $this->commands([EventSelector::class]);
    }

    public function register(): void
    {

    }
}