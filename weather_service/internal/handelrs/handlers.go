package handelrs

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	weatherAPI "github.com/ilyaytrewq/WeatherServiceAPI/internal/weatherserviceapi"
)

func NewRouter() http.Handler {
	r := chi.NewRouter()
	r.Use(requestLogger)
	r.Use(jsonContentType)
	r.MethodNotAllowed(methodNotAllowed)
	r.NotFound(notFound)

	r.Route("/v1", func(r chi.Router) {
		r.Post("/createUser", createUserHandler)
		r.Handle("/changeUserData", http.HandlerFunc(changeUserDataHandler))
		r.Get("/getUserData", getUserDataHandler)
		r.Delete("/deleteUser", deleteUserHandler)
	})

	return r
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Printf("Handler: %s %s from %s", r.Method, r.URL.Path, r.RemoteAddr)
		next.ServeHTTP(w, r)
	})
}

func jsonContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		next.ServeHTTP(w, r)
	})
}

func methodNotAllowed(w http.ResponseWriter, r *http.Request) {
	log.Printf("Handler: wrong method %s for %s", r.Method, r.URL.Path)
	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

func notFound(w http.ResponseWriter, r *http.Request) {
	log.Printf("Handler: not found %s %s", r.Method, r.URL.Path)
	http.Error(w, "Not found", http.StatusNotFound)
}

func createUserHandler(w http.ResponseWriter, r *http.Request) {
	if err := weatherAPI.CreateUser(r); err != nil {
		if errors.Is(err, weatherAPI.ErrUserExist) {
			http.Error(w, fmt.Sprintf("RegisterUser error: %v", err), http.StatusConflict)
			log.Printf("Handler: createUser conflict: %v", err)
			return
		}
		log.Printf("Handler: createUser error: %v", err)
		http.Error(w, fmt.Sprintf("RegisterUser error: %v", err), http.StatusBadRequest)
		return
	}

	response, err := beautifulResponse("User created succsessfully")
	if err != nil {
		log.Printf("Handler: %v", err)
		http.Error(w, fmt.Sprintf("Marshall error: %v", err), http.StatusInternalServerError)
	}

	log.Printf("Handler: user created successfully")
	w.WriteHeader(http.StatusCreated)
	w.Write(response)
}

func changeUserDataHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		methodNotAllowed(w, r)
		return
	}
	if err := weatherAPI.ChangeUserData(r); err != nil {
		log.Printf("Handler: changeUserData error: %v", err)
		http.Error(w, fmt.Sprintf("changeUserData error: %v", err), http.StatusBadRequest)
		return
	}

	response, err := beautifulResponse("User data updated succsessfully")
	if err != nil {
		log.Printf("Handler: %v", err)
		http.Error(w, fmt.Sprintf("Marshall error: %v", err), http.StatusInternalServerError)
	}

	log.Printf("Handler: user data updated successfully")
	w.WriteHeader(http.StatusOK)
	w.Write(response)
}

func getUserDataHandler(w http.ResponseWriter, r *http.Request) {
	userData, err := weatherAPI.GetUserData(r)
	if err != nil {
		log.Printf("Handler: getUserData error: %v", err)
		http.Error(w, fmt.Sprintf("getUserData error: %v", err), http.StatusBadRequest)
		return
	}

	log.Printf("Handler: user data fetched for %s", userData.Email)
	response := fmt.Sprintf("{\n\t\"message\": %s,\n \t\"cities : [%s]\"\n}\n", userData.Email, strings.Join(userData.Cities, `","`))
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(response))
}

func deleteUserHandler(w http.ResponseWriter, r *http.Request) {
	if err := weatherAPI.DeleteUser(r); err != nil {
		log.Printf("Handler: deleteUser error: %v", err)
		http.Error(w, fmt.Sprintf("deleteUser error: %v", err), http.StatusBadRequest)
		return
	}

	response, err := beautifulResponse("User deleted succsessfully")
	if err != nil {
		log.Printf("Handler: %v", err)
		http.Error(w, fmt.Sprintf("Marshall error: %v", err), http.StatusInternalServerError)
	}

	log.Printf("Handler: user deleted successfully")
	w.WriteHeader(http.StatusOK)
	w.Write(response)
}

func beautifulResponse(s string) ([]byte, error) {
	response, err := json.MarshalIndent(map[string]string{"message": s}, "", "\t")
	if err != nil {
		return nil, fmt.Errorf("beatiful Response error: %v", err)
	}
	return append(response, '\n'), nil
}
