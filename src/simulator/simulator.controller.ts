import { Controller, Get, HttpCode, Post } from '@nestjs/common';
import { SimulatorService } from './simulator.service';

@Controller('simulator')
export class SimulatorController {
  constructor(private readonly simulator: SimulatorService) {}

  @Get('status')
  status() {
    return this.simulator.status();
  }

  @Get('statistics')
  statistics() {
    return this.simulator.statistics();
  }

  @Post('start')
  @HttpCode(200)
  start() {
    return this.simulator.start();
  }

  @Post('stop')
  @HttpCode(200)
  stop() {
    return this.simulator.stop();
  }
}
