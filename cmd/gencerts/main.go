// Command gencerts creates a short-lived self-signed CA and mTLS certificates
// for all targets (targets.json), clients (clients.json) and API users (api-users.json).
// Two CAs: measurement (targets, clients) and API (client API servers, API users).
//
// Existing certificates are never overwritten: a complete valid set -> exit 0 without
// changes; a partial set or an expired CA -> error. -force regenerates everything (new CA).
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
	"github.com/tvojacek/throughput-meter/internal/pki"
)

func main() {
	targetsPath := flag.String("targets", "config/targets.json", "targets definition (also the client allowlist)")
	clientsPath := flag.String("clients", "config/clients.json", "clients definition (Client services)")
	apiUsersPath := flag.String("api-users", "config/api-users.json", "API users definition (callers of the Client API, e.g. cli)")
	out := flag.String("out", "certs", "dedicated output directory; target/, client/ and api-user/ in it are replaced with everything in them when certificates are generated")
	validity := flag.Duration("validity", pki.DefaultValidity, "validity of CA and all certificates")
	force := flag.Bool("force", false, "regenerate all certificates (new CA) even if they exist; restart services afterwards")
	flag.Parse()

	if err := run(*targetsPath, *clientsPath, *apiUsersPath, *out, *validity, *force); err != nil {
		fmt.Fprintln(os.Stderr, "gencerts:", err)
		os.Exit(1)
	}
}

func run(targetsPath, clientsPath, apiUsersPath, outputPath string, validity time.Duration, force bool) error {
	targets, err := inventory.LoadTargets(targetsPath)
	if err != nil {
		return err
	}
	clients, err := inventory.LoadClients(clientsPath)
	if err != nil {
		return err
	}
	apiUsers, err := inventory.LoadAPIUsers(apiUsersPath)
	if err != nil {
		return err
	}
	set := pki.Set{Targets: targets, Clients: clients, APIUsers: apiUsers}
	if validity <= 0 {
		return fmt.Errorf("validity must be positive")
	}
	if !force {
		ok, notAfter, verr := pki.VerifyExisting(outputPath, set, time.Now())
		if verr != nil {
			return fmt.Errorf("%s: %w (regenerate with -force, then restart services)", outputPath, verr)
		}
		if ok {
			fmt.Println("certificates exist, nothing written; valid until", notAfter.UTC().Format(time.RFC3339))
			return nil
		}
	}
	// issue everything in memory first: a config error leaves the existing certificates as they are
	res, err := pki.Generate(outputPath, set, validity)
	if err != nil {
		return err
	}
	for _, f := range res.Files {
		fmt.Println("wrote", f)
	}
	fmt.Println("valid until", res.NotAfter.UTC().Format(time.RFC3339))
	return nil
}
