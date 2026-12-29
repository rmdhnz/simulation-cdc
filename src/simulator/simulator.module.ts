import { Module } from '@nestjs/common';
import { BrokerModule } from '../broker/broker.module';
import { TransactionModule } from '../transaction/transaction.module';
import { SimulatorController } from './simulator.controller';
import { SimulatorService } from './simulator.service';
import { SimulatorStatisticsService } from './simulator-statistics.service';

@Module({
  imports: [BrokerModule, TransactionModule],
  controllers: [SimulatorController],
  providers: [SimulatorService, SimulatorStatisticsService],
  exports: [SimulatorService],
})
export class SimulatorModule {}
