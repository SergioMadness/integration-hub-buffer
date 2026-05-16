<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Route;
use professionalweb\IntegrationHub\IntegrationHubBuffer\Http\Controllers\EventController;

Route::group(['prefix' => 'api/v1', 'middleware' => ['api']], static function (): void {
    Route::group(['middleware' => ['auth']], static function (): void {
        Route::post('/events', [EventController::class, 'store']);
    });

    Route::group(['middleware' => ['b2bAuth']], static function (): void {
        Route::post('events', [EventController::class, 'store']);
    });
});
