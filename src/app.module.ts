import { Module } from '@nestjs/common';
import { SettingsModule } from './config/settings.module';
import { HealthController } from './health/health.controller';
import { SimulatorModule } from './simulator/simulator.module';

@Module({
  imports: [SettingsModule, SimulatorModule],
  controllers: [HealthController],
})
export class AppModule {}
