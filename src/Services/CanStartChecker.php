<?php namespace CBS\IntegrationHub\IntegrationHubBuffer\Services;

use professionalweb\IntegrationHub\IntegrationHub\Interfaces\Models\Request;
use CBS\IntegrationHub\IntegrationHubBuffer\Interfaces\CanStartChecker as ICanStartChecker;

/**
 * Service to check start availability
 * @package CBS\IntegrationHub\IntegrationHubBuffer\Services
 */
class CanStartChecker implements ICanStartChecker
{
    /**
     * Check it
     *
     * @param array $data
     *
     * @return bool
     */
    public function check(array $data = []): bool
    {
        $interval = config('buffer.interval', '');
        $conditions = config('buffer.filter', []);

        foreach ($conditions as $key => $value) {
            if (!isset($data[$key]) || (\is_array($data[$key]) && !in_array($value, $data[$key])) || $data[$key] != $value) {
                return false;
            }
        }

        return $this->checkInterval($interval);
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
}