package controller

import "context"

func (s *Service) runAppMailScheduler(ctx context.Context) {
	s.appMail.Run(ctx, s.Store.AppMailExecutor(), s.Config.AppBaseDomain, s.Logger)
}
