package usecases

type UserData struct {
	Email    string   `json:"email"`
	Password string   `json:"password,omitempty"`
	Cities   []string `json:"cities"`
}

type User struct {
	Email        string
	PasswordHash string
	Cities       []string
}

type EmailTask struct {
	To      string
	Subject string
	Body    string
	Type    string
	Meta    map[string]interface{}
}
