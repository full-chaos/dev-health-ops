package config

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

func queueSelection(spec Spec, lookup secrets.LookupEnv) ([]string, error) {
	if !spec.RequireQueues {
		if len(spec.Queues) > 0 {
			return nil, fmt.Errorf("%s does not accept queue selection", spec.Service)
		}
		return nil, nil
	}
	if spec.Profile != "" {
		return nil, fmt.Errorf("%s cannot combine queue selection with profiles", spec.Service)
	}

	// Queue topology is flag-only on purpose (CHAOS-3875). Every deploy
	// artifact -- Compose, Swarm, raw Kubernetes, and the Helm chart -- passes
	// --queues, so the parallel DEV_HEALTH_QUEUES env path bought nothing but a
	// second way to say the same thing and a conflict branch to detect the two
	// disagreeing.
	rawValues := append([]string(nil), spec.Queues...)
	if len(rawValues) == 0 {
		return nil, errors.New("at least one worker queue is required")
	}

	seen := make(map[string]struct{})
	queues := make([]string, 0, len(rawValues))
	for _, raw := range rawValues {
		for _, item := range strings.Split(raw, ",") {
			queue := strings.TrimSpace(item)
			if !validQueueName(queue) {
				return nil, fmt.Errorf("worker queue %q is not a valid registered queue name", queue)
			}
			if _, duplicate := seen[queue]; duplicate {
				return nil, fmt.Errorf("worker queue %q is selected more than once", queue)
			}
			seen[queue] = struct{}{}
			queues = append(queues, queue)
		}
	}
	slices.Sort(queues)
	return queues, nil
}

func workerQueueRuntime(spec Spec, lookup secrets.LookupEnv, queues []string) (string, map[string]int, error) {
	group := strings.TrimSpace(envOrDefault(lookup, "DEV_HEALTH_WORKER_GROUP", ""))
	encoded := strings.TrimSpace(envOrDefault(lookup, "DEV_HEALTH_QUEUE_CONCURRENCY", ""))
	if !spec.RequireQueues {
		if group != "" || encoded != "" {
			return "", nil, fmt.Errorf("%s does not accept worker queue runtime settings", spec.Service)
		}
		return "", nil, nil
	}
	if group == "" {
		group = "worker"
	}
	groupSetting := settingLabel("DEV_HEALTH_WORKER_GROUP")
	if len(group) > 64 {
		return "", nil, fmt.Errorf("%s exceeds 64 characters", groupSetting)
	}
	if err := validateName(groupSetting, group); err != nil {
		return "", nil, err
	}
	if encoded == "" {
		return "", nil, fmt.Errorf("%s is required", settingLabel("DEV_HEALTH_QUEUE_CONCURRENCY"))
	}
	concurrency := make(map[string]int)
	for _, item := range strings.Split(encoded, ",") {
		parts := strings.Split(item, "=")
		if len(parts) != 2 {
			return "", nil, errors.New("queue concurrency must use queue=workers entries")
		}
		queue := strings.TrimSpace(parts[0])
		workers, parseErr := strconv.Atoi(strings.TrimSpace(parts[1]))
		if !validQueueName(queue) || parseErr != nil || workers < 1 || workers > 10_000 {
			return "", nil, errors.New("queue concurrency has an invalid entry")
		}
		if _, duplicate := concurrency[queue]; duplicate {
			return "", nil, fmt.Errorf("queue concurrency for %q is defined more than once", queue)
		}
		concurrency[queue] = workers
	}
	if len(concurrency) != len(queues) {
		return "", nil, errors.New("queue concurrency must cover the selected queues exactly")
	}
	for _, queue := range queues {
		if concurrency[queue] < 1 {
			return "", nil, errors.New("queue concurrency must cover the selected queues exactly")
		}
	}
	return group, concurrency, nil
}

func formatQueueConcurrency(concurrency map[string]int) string {
	queues := make([]string, 0, len(concurrency))
	for queue := range concurrency {
		queues = append(queues, queue)
	}
	slices.Sort(queues)
	values := make([]string, 0, len(queues))
	for _, queue := range queues {
		values = append(values, fmt.Sprintf("%s=%d", queue, concurrency[queue]))
	}
	return strings.Join(values, ",")
}

func validQueueName(value string) bool {
	if len(value) == 0 || len(value) > 96 || value[0] < 'a' || value[0] > 'z' {
		return false
	}
	for _, char := range value[1:] {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') ||
			char == '.' || char == '_' || char == '-' {
			continue
		}
		return false
	}
	return true
}
