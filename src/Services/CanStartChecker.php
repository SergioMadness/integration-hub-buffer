<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Services;

use professionalweb\IntegrationHub\Bitrix24\Interfaces\Bitrix24Service;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker as ICanStartChecker;

/**
 * Service to check start availability
 * @package CBS\IntegrationHub\IntegrationHubBuffer\Services
 */
class CanStartChecker implements ICanStartChecker
{
    /**
     * @var Bitrix24Service
     */
    private $bitrix24Service;

    public function __construct(Bitrix24Service $bitrix24Service)
    {
        $this->setBitrix24Service($bitrix24Service);
    }

    /**
     * Check it
     *
     * @return bool
     */
    public function check(): bool
    {
        $interval = config('buffer.interval', '');
        $userIdsToCheck = config('buffer.managers', []);

        return $this->checkInterval($interval) && !empty($this->getBitrix24Service()->filterOnline($userIdsToCheck));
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

    /**
     * @return Bitrix24Service
     */
    public function getBitrix24Service(): Bitrix24Service
    {
        $this->bitrix24Service->setSettings(config('buffer.bitrix', []));

        return $this->bitrix24Service;
    }

    /**
     * @param Bitrix24Service $bitrix24Service
     *
     * @return CanStartChecker
     */
    public function setBitrix24Service(Bitrix24Service $bitrix24Service): self
    {
        $this->bitrix24Service = $bitrix24Service;

        return $this;
    }
}