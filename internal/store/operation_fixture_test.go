package store

import "fugue/internal/model"

// Store transition fixtures deliberately seed intermediate and historical
// states. Production managed writers always require a claimed attempt.
func (s *Store) completeFixture(id, manifestPath, message string) (model.Operation, error) {
	return s.completeFixtureWithResult(id, manifestPath, message, nil, nil)
}
func (s *Store) completeFixtureWithResult(id, manifestPath, message string, spec *model.AppSpec, source *model.AppSource) (model.Operation, error) {
	return s.pgCompleteOperationGuarded(id, "", manifestPath, message, spec, source, nil, nil)
}
