<?php

Route::group(['prefix' => 'api/v1', 'middleware' => ['api'], 'namespace' => 'CBS\IntegrationHub\IntegrationHubBuffer\Http\Controllers'], function () {
    Route::group(['middleware' => ['auth']], function () {
        Route::post('/events', 'EventController@store');
    });

    Route::group(['middleware' => ['b2bAuth']], function () {
        Route::post('events', 'EventController@store');
    });
});