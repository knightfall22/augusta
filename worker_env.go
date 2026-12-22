package augusta

import "github.com/knightfall22/augusta/config"

// WorkerOptsFromEnv builds WorkerOpts from AUGUSTA_WORKER_* environment
// variables; see config.LoadWorker for the full list. Processor, Logger and
// TracerProvider are left for the caller to set:
//
//	opts, err := augusta.WorkerOptsFromEnv()
//	if err != nil {
//		log.Fatal(err)
//	}
//	opts.Processor = MyProcessor{}
//	worker, err := augusta.NewWorker(opts)
func WorkerOptsFromEnv() (WorkerOpts, error) {
	cfg, err := config.LoadWorker()
	if err != nil {
		return WorkerOpts{}, err
	}

	return WorkerOpts{
		ID:                           cfg.ID,
		SchedulerAddr:                cfg.SchedulerAddr,
		Tags:                         cfg.Tags,
		WorkerHeartbeatInterval:      cfg.HeartbeatInterval,
		ActiveWorkerHeartBeatTimeout: cfg.ActiveTaskHeartbeatTimeout,
		BatchTask:                    cfg.BatchTask,
		BatchTaskTimeout:             cfg.BatchTaskTimeout,
		BatchMaxSize:                 cfg.BatchMaxSize,
		Certs:                        cfg.TLS,
	}, nil
}
