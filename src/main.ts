import { Logger, ShutdownSignal } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { SETTINGS, type Settings } from './config/settings';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  const config = app.get<Settings>(SETTINGS);
  app.enableShutdownHooks([ShutdownSignal.SIGINT, ShutdownSignal.SIGTERM]);
  await app.listen(config.port, '0.0.0.0');
  Logger.log(
    `Simulator API listening on port ${config.port} (${config.nodeEnv}, ${config.broker})`,
    'Bootstrap',
  );
}

void bootstrap().catch((error: unknown) => {
  Logger.error(String(error), 'Bootstrap');
  process.exit(1);
});
