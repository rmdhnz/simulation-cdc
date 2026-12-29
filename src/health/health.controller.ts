import { Controller, Get } from '@nestjs/common';
import { SimulatorService } from '../simulator/simulator.service';

@Controller('health')
export class HealthController {
  constructor(private readonly simulator: SimulatorService) {}

  @Get()
  health() {
    const { state, broker, connected } = this.simulator.status();
    return {
      status: state === 'paused' || state === 'retrying' ? 'degraded' : 'ok',
      state,
      broker,
      connected,
    };
  }
}
