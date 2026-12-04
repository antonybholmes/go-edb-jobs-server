package main

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-edb-jobs-service/config"
	"github.com/antonybholmes/go-edb-jobs-service/local"

	dbjobs "github.com/antonybholmes/go-jobs/db"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/log"
	awsweb "github.com/antonybholmes/go-web/aws"
)

type (
	SubmitJobConsumer struct {
		config      *config.AppConfig
		client      *sqs.Client
		s3Store     *awsweb.S3Store
		s3JobStore  *awsjobs.S3JobStore
		runJobQueue *awsjobs.SQSJobQueue
		emailQueue  jobs.MailQueue
		dbStore     *dbjobs.PostgresStore

		handlers map[jobs.JobType]local.JobFunc
	}

	RunJobConsumer struct {
		config          *config.AppConfig
		client          *sqs.Client
		s3Store         *awsweb.S3Store
		s3JobStore      *awsjobs.S3JobStore
		cloudFrontStore *awsweb.CloudFrontStore
		submitJobQueue  *awsjobs.SQSJobQueue
		emailQueue      jobs.MailQueue
		dbStore         *dbjobs.PostgresRunStore

		handlers map[jobs.JobType]local.JobFunc
	}
)

func NewSubmitJobConsumer(cfg *config.AppConfig,
	sqsClient *sqs.Client,
	s3Store *awsweb.S3Store,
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

	sqsConsumer, err := awsweb.NewSQSConsumer(c.client,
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

		log.Debug().Msgf("Processing submit job: job ID: %v, status: %v, type: %v  ", job.ID, job.Status, jobs.JobStatusSubmitted)

		// add bucket and other necessary metadata to the job
		job.Bucket = c.config.AWS.S3.Buckets.Jobs

		// we must add keys to each job file
		for _, file := range job.Files {
			file.ObjectKey = awsjobs.MakeS3JobFileInputKey(job, file)
		}

		if err := c.dbStore.InsertJob(ctx, job); err != nil {
			return err
		}

		// Send a submitted email
		mailItem := jobs.NewJobMailItem(job)

		if err := c.emailQueue.SendMail(ctx, mailItem); err != nil {
			return fmt.Errorf("send email for job %s: %w", job.ID, err)
		}

		return nil

	})

	return nil
}

func NewRunJobConsumer(cfg *config.AppConfig,
	sqsClient *sqs.Client,
	s3Store *awsweb.S3Store,
	s3JobStore *awsjobs.S3JobStore,
	cloudFrontStore *awsweb.CloudFrontStore,
	dbStore *dbjobs.PostgresRunStore,
	emailQueue jobs.MailQueue,
	handlers map[jobs.JobType]local.JobFunc,
) *RunJobConsumer {
	return &RunJobConsumer{
		config:          cfg,
		client:          sqsClient,
		s3Store:         s3Store,
		s3JobStore:      s3JobStore,
		dbStore:         dbStore,
		cloudFrontStore: cloudFrontStore,
		emailQueue:      emailQueue,
		handlers:        handlers,
	}
}

func (c *RunJobConsumer) ConsumeJobs(ctx context.Context) error {

	sqsConsumer, err := awsweb.NewSQSConsumer(c.client,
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
		c.cloudFrontStore,
		c.emailQueue,
		c.config.Files.TmpDir,
		c.handlers)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v", job.ID, job.Status, job.Type)

		return processor.ProcessFile(ctx, job)
	})

	return nil
}
