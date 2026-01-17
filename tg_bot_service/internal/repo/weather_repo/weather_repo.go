package weather_repo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/rs/zerolog/log"

	"github.com/ilyaytrewq/tg_bot_service/internal/config"
	"github.com/ilyaytrewq/tg_bot_service/internal/domain"
	"github.com/ilyaytrewq/tg_bot_service/internal/repo"
)

type WeatherRepo struct {
	baseUrl       string
	getUserUrl    string
	createUserUrl string
	updateUserUrl string
	deleteUserUrl string
	port          int
	client        *http.Client
}

func NewWeatherRepo(config config.WeatherConfig) (*WeatherRepo, error) {
	return &WeatherRepo{
		baseUrl:       config.Url,
		getUserUrl:    config.GetUser,
		createUserUrl: config.CreateUser,
		updateUserUrl: config.UpdateUser,
		deleteUserUrl: config.DeleteUser,
		port:          config.Port,
		client: &http.Client{
			Timeout: time.Second * 10,
		},
	}, nil
}

func (wr *WeatherRepo) GetByID(ctx context.Context, tgUserID int64) (domain.User, bool, error) {
	reqUrl := fmt.Sprintf("%s:%d/%s",
		strings.TrimRight(wr.baseUrl, "/"),
		wr.port,
		strings.TrimLeft(wr.getUserUrl, "/"),
	)

	req, err := http.NewRequestWithContext(ctx, "GET", reqUrl, nil)
	if err != nil {
		return domain.User{}, false, errors.Wrap(err, "failed to create request")
	}

	q := req.URL.Query()
	q.Set("user_id", strconv.FormatInt(tgUserID, 10))
	req.URL.RawQuery = q.Encode()

	req.Header.Set("Accept", "application/json")

	resp, err := wr.client.Do(req)
	if err != nil {
		return domain.User{}, false, errors.Wrap(err, "failed to send request")
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Error().Err(err).Msg("failed to close response body")
		}
	}()

	if resp.StatusCode == http.StatusNotFound {
		return domain.User{}, false, repo.ErrUserNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return domain.User{}, false, errors.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	user := domain.User{}
	if err = json.NewDecoder(resp.Body).Decode(&user); err != nil {
		return domain.User{}, false, errors.Wrap(err, "failed to decode response")
	}

	return user, true, nil
}

func (wr *WeatherRepo) Upsert(ctx context.Context, u domain.User) error {
	_, ok, err := wr.GetByID(ctx, u.TelegramUserID)
	if err != nil {
		return errors.Wrap(err, "failed to get user by id")
	}

	reqUrl := fmt.Sprintf("%s:%d/",
		strings.TrimRight(wr.baseUrl, "/"),
		wr.port,
	)
	if !ok {
		reqUrl += strings.TrimLeft(wr.createUserUrl, "/")
	} else {
		reqUrl += strings.TrimLeft(wr.updateUserUrl, "/")
	}

	req, err := http.NewRequestWithContext(ctx, "POST", reqUrl, nil)
	if err != nil {
		return errors.Wrap(err, "failed to create request")
	}
	req.Header.Add("Accept", "application/json")
	req.Header.Add("Content-Type", "application/json")

	resp, err := wr.client.Do(req)
	if err != nil {
		return errors.Wrap(err, "failed to send request")
	}

	if resp.StatusCode != http.StatusOK {
		return errors.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
}
