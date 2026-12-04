package config

import (
	"crypto"
	"os"
	"sync"

	"github.com/antonybholmes/go-sys"
	"github.com/antonybholmes/go-sys/auth"
	"github.com/antonybholmes/go-sys/env"
	"github.com/antonybholmes/go-sys/log"

	"go.yaml.in/yaml/v4"
)

type AppConfig struct {
	Auth struct {
		Keys struct {
			JwtES256PublicKey crypto.PublicKey `yaml:"-"`
		} `yaml:"-"`
	} `yaml:"-"`
	AWS struct {
		S3 struct {
			Buckets struct {
				Jobs string `yaml:"-"`
			} `yaml:"-"`
			Folder string `yaml:"folder"`
		} `yaml:"s3"`
		CloudFront struct {
			Jobs struct {
				PrivateRSAKey crypto.Signer `yaml:"-"`
				KeyPairID     string        `yaml:"-"`
			}
		} `yaml:"-"`
		SQS struct {
			QueueURLs struct {
				Email string `yaml:"-"`
				Jobs  struct {
					Submit  string `yaml:"-"`
					Workers struct {
						Test   string `yaml:"-"`
						Crispr string `yaml:"-"`
					} `yaml:"-"`
				} `yaml:"-"`
			} `yaml:"-"`
			Threads         int `yaml:"threads"`
			WaitTimeSecs    int `yaml:"waitTimeSecs"`
			MaxReceiveCount int `yaml:"maxReceiveCount"`
		} `yaml:"sqs"`
	} `yaml:"aws"`
	Scripts struct {
		Python struct {
			Virtualenvs struct {
				Test struct {
					Path string `yaml:"path"`
				} `yaml:"test"`
				Crispr struct {
					Path string `yaml:"path"`
				} `yaml:"crispr"`
			} `yaml:"virtualenvs"`
		} `yaml:"python"`
	} `yaml:"scripts"`
	Files struct {
		TmpDir string `yaml:"tmp"`
	} `yaml:"files"`
	Jobs struct {
		Domain string `yaml:"domain"`
	} `yaml:"jobs"`
	App struct {
		URL         string `yaml:"url"`
		Domain      string `yaml:"domain"`
		LogFile     string `yaml:"logFile"`
		Port        string `yaml:"port"`
		DatabaseURL string `yaml:"-"`
		Email       struct {
			From string `yaml:"from"`
		} `yaml:"email"`
		Version         sys.VersionInfo `yaml:"-"`
		TrustedProxies  []string        `yaml:"trustedProxies"`
		MaxBodyBytes    int64           `yaml:"maxBodyBytes"`
		PollIntervalSec int             `yaml:"pollIntervalSeconds"`
	} `yaml:"app"`
	Cors struct {
		AllowOrigins     []string `yaml:"allowOrigins"`
		AllowMethods     []string `yaml:"allowMethods"`
		AllowHeaders     []string `yaml:"allowHeaders"`
		AllowCredentials bool     `yaml:"allowCredentials"`
		MaxAge           int      `yaml:"maxAge"`
	} `yaml:"cors"`
	Outbox struct {
		Duration int `yaml:"duration"`
	} `yaml:"outbox"`
}

const (
	Name       = "Experiments Job Server"
	AppName    = "edb-job-server"
	Copyright  = "Copyright (C) 2026 Antony Holmes"
	ConfigFile = "config.yaml"
)

var (
	cfg  *AppConfig
	once sync.Once
)

func Load() *AppConfig {
	data, err := os.ReadFile(ConfigFile)

	if err != nil {
		log.Fatal().Msgf("failed to parse config file: %v", err)
		os.Exit(1)
	}

	var cfg AppConfig

	if err := yaml.Load(data, &cfg); err != nil {
		log.Fatal().Msgf("failed to parse config file: %v", err)
		os.Exit(1)
	}

	cfg.App.Version = sys.Must(sys.LoadVersionInfo("version.json"))

	cfg.App.DatabaseURL = env.EnvOrMust("DATABASE_URL", cfg.App.DatabaseURL)
	cfg.AWS.S3.Buckets.Jobs = env.EnvOrMust("AWS_S3_JOBS_BUCKET", cfg.AWS.S3.Buckets.Jobs)
	cfg.AWS.SQS.QueueURLs.Jobs.Submit = env.EnvOrMust("AWS_SQS_JOBS_SUBMIT_URL", cfg.AWS.SQS.QueueURLs.Jobs.Submit)
	cfg.AWS.SQS.QueueURLs.Jobs.Workers.Test = env.EnvOrMust("AWS_SQS_JOBS_TEST_WORKER_URL", cfg.AWS.SQS.QueueURLs.Jobs.Workers.Test)
	cfg.AWS.SQS.QueueURLs.Jobs.Workers.Crispr = env.EnvOrMust("AWS_SQS_JOBS_CRISPR_WORKER_URL", cfg.AWS.SQS.QueueURLs.Jobs.Workers.Crispr)
	cfg.AWS.SQS.QueueURLs.Email = env.EnvOrMust("AWS_SQS_EMAIL_URL", cfg.AWS.SQS.QueueURLs.Email)

	cfg.AWS.CloudFront.Jobs.KeyPairID = env.EnvOrMust("AWS_CLOUDFRONT_JOBS_KEY_PAIR_ID", cfg.AWS.CloudFront.Jobs.KeyPairID)

	//
	// Load EC keys
	//

	cfg.Auth.Keys.JwtES256PublicKey, err = auth.LoadPublicPEM("jwt.es256.public.pem")
	if err != nil {
		log.Fatal().Msgf("%s", err)
	}

	cfg.AWS.CloudFront.Jobs.PrivateRSAKey, err = auth.LoadPrivatePEM("cloudfront.rsa.private.pem")
	if err != nil {
		log.Fatal().Msgf("%s", err)
	}

	return &cfg
}

// func Instance() *AppConfig {
// 	once.Do(func() {
// 		cfg = LoadConfig()
// 	})

// 	return cfg
// }
