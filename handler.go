package main

import (
	"context"

	"github.com/antonybholmes/go-edb-jobs-server/config"
	"github.com/antonybholmes/go-edb-jobs-server/local"

	dbjobs "github.com/antonybholmes/go-jobs/db"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awssys "github.com/antonybholmes/go-sys/aws"
	"github.com/antonybholmes/go-sys/log"
)

type (
	SubmitJobConsumer struct {
		config      *config.AppConfig
		client      *sqs.Client
		s3Store     *awssys.S3Store
		s3JobStore  *awsjobs.S3JobStore
		runJobQueue *awsjobs.SQSJobQueue
		emailQueue  jobs.MailQueue
		dbStore     *dbjobs.PostgresStore

		handlers map[jobs.JobType]local.JobFunc
	}

	RunJobConsumer struct {
		config         *config.AppConfig
		client         *sqs.Client
		s3Store        *awssys.S3Store
		s3JobStore     *awsjobs.S3JobStore
		submitJobQueue *awsjobs.SQSJobQueue
		emailQueue     jobs.MailQueue
		dbStore        *dbjobs.PostgresRunStore

		handlers map[jobs.JobType]local.JobFunc
	}
)

func NewSubmitJobConsumer(cfg *config.AppConfig,
	sqsClient *sqs.Client,
	s3Store *awssys.S3Store,
	s3JobStore *awsjobs.S3JobStore,
	dbStore *dbjobs.PostgresStore,
	runJobQueue *awsjobs.SQSJobQueue,
	emailQueue jobs.MailQueue,
	handlers map[jobs.JobType]local.JobFunc,
) *SubmitJobConsumer {
	return &SubmitJobConsumer{
		config: cfg,

		client:      sqsClient,
		runJobQueue: runJobQueue,
		s3Store:     s3Store,
		s3JobStore:  s3JobStore,
		emailQueue:  emailQueue,
		dbStore:     dbStore,
		handlers:    handlers,
	}
}

func (c *SubmitJobConsumer) ConsumeJobs(ctx context.Context) error {

	sqsConsumer, err := awssys.NewSQSConsumer(c.client,
		c.config.AWS.SQS.QueueURLs.Jobs.Submit,
		c.config.AWS.SQS.Threads,
		c.config.AWS.SQS.WaitTimeSecs,
		c.config.AWS.SQS.MaxReceiveCount,
	)

	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create SQS consumer")
	}

	consumer := awsjobs.NewSQSJobConsumer(sqsConsumer)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v  ", job.ID, job.Status, jobs.JobStatusSubmitted)

		return c.dbStore.InsertJob(ctx, job)

	})

	return nil
}

func NewRunJobConsumer(cfg *config.AppConfig,
	sqsClient *sqs.Client,
	s3Store *awssys.S3Store,
	s3JobStore *awsjobs.S3JobStore,
	dbStore *dbjobs.PostgresRunStore,
	emailQueue jobs.MailQueue,
	handlers map[jobs.JobType]local.JobFunc,
) *RunJobConsumer {
	return &RunJobConsumer{
		config:     cfg,
		client:     sqsClient,
		s3Store:    s3Store,
		s3JobStore: s3JobStore,
		dbStore:    dbStore,
		emailQueue: emailQueue,
		handlers:   handlers,
	}
}

func (c *RunJobConsumer) ConsumeJobs(ctx context.Context) error {

	sqsConsumer, err := awssys.NewSQSConsumer(c.client,
		c.config.AWS.SQS.QueueURLs.Jobs.Run,
		c.config.AWS.SQS.Threads,
		c.config.AWS.SQS.WaitTimeSecs,
		c.config.AWS.SQS.MaxReceiveCount,
	)

	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create SQS consumer")
	}

	consumer := awsjobs.NewSQSJobConsumer(sqsConsumer)

	processor := local.NewLocalFileJobProcessor(c.s3Store,
		c.s3JobStore,
		c.dbStore,
		c.config.Files.TmpDir,
		c.handlers)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v  ", job.ID, job.Status)

		return processor.ProcessFile(ctx, job)

	})

	return nil
}
