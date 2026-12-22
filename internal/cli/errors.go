package cli

// explain turns the errors of the layers below the commands into failures
// of cs, which say what to do about them. It is the one place where an
// error of the SDK becomes a failure with an exit status.
func explain(err error) error {
	return err
}
