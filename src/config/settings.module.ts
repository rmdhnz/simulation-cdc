import { Global, Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';

import { parseSettings, SETTINGS, type Settings } from './settings';

@Global()
@Module({
  imports: [
    ConfigModule.forRoot({
      validate: (env) => ({ settings: parseSettings(env) }),
    }),
  ],
  providers: [
    {
      provide: SETTINGS,
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        config.getOrThrow<Settings>('settings'),
    },
  ],
  exports: [SETTINGS],
})
export class SettingsModule {}
