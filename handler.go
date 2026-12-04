package main

// import (
// 	"context"

// 	"github.com/antonybholmes/go-edb-jobs-service/config"
// 	"github.com/antonybholmes/go-jobs/local"

// 	dbjobs "github.com/antonybholmes/go-jobs/db"
// 	"github.com/aws/aws-sdk-go-v2/service/sqs"

// 	"github.com/antonybholmes/go-jobs"
// 	awsjobs "github.com/antonybholmes/go-jobs/aws"
// 	"github.com/antonybholmes/go-sys/log"
// 	awsweb "github.com/antonybholmes/go-web/aws"
// )

// type (
// 	RunJobConsumer struct {
// 		config          *config.AppConfig
// 		client          *sqs.Client
// 		s3Store         *awsweb.S3Store
// 		s3JobStore      *awsjobs.S3JobStore
// 		cloudFrontStore *awsweb.CloudFrontStore
// 		submitJobQueue  *awsjobs.SQSJobQueue
// 		emailQueue      jobs.MailQueue
// 		dbStore         *dbjobs.PostgresRunStore

// 		handler local.JobFunc
// 	}
// )

// func NewRunJobConsumer(cfg *config.AppConfig,
// 	sqsClient *sqs.Client,
// 	s3Store *awsweb.S3Store,
// 	s3JobStore *awsjobs.S3JobStore,
// 	cloudFrontStore *awsweb.CloudFrontStore,
// 	dbStore *dbjobs.PostgresRunStore,
// 	emailQueue jobs.MailQueue,
// 	handler local.JobFunc,
// ) *RunJobConsumer {
// 	return &RunJobConsumer{
// 		config:          cfg,
// 		client:          sqsClient,
// 		s3Store:         s3Store,
// 		s3JobStore:      s3JobStore,
// 		dbStore:         dbStore,
// 		cloudFrontStore: cloudFrontStore,
// 		emailQueue:      emailQueue,
// 		handler:         handler,
// 	}
// }

// func (c *RunJobConsumer) ConsumeJobs(ctx context.Context) error {

// 	sqsConsumer, err := awsweb.NewSQSConsumer(c.client,
// 		c.config.AWS.SQS.QueueURLs.Jobs.Run,
// 		c.config.AWS.SQS.Threads,
// 		c.config.AWS.SQS.WaitTimeSecs,
// 		c.config.AWS.SQS.MaxReceiveCount,
// 	)

// 	if err != nil {
// 		log.Fatal().Err(err).Msg("Failed to create SQS consumer")
// 	}

// 	consumer := awsjobs.NewSQSJobConsumer(sqsConsumer)

// 	processor := local.NewLocalFileJobProcessor(c.s3Store,
// 		c.s3JobStore,
// 		c.dbStore,
// 		c.cloudFrontStore,
// 		c.emailQueue,
// 		c.config.Files.TmpDir,
// 		c.handler)

// 	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
// 		// Process the job here

// 		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v", job.ID, job.Status, job.Type)

// 		return processor.ProcessFile(ctx, job)
// 	})

// 	return nil
// }
